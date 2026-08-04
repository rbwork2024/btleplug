// btleplug Source Code File
//
// Copyright 2020 Nonpolynomial Labs LLC. All rights reserved.
//
// Licensed under the BSD 3-Clause license. See LICENSE file in the project root
// for full license information.
//
// Some portions of this file are taken and/or modified from Rumble
// (https://github.com/mwylde/rumble), using a dual MIT/Apache License under the
// following copyright:
//
// Copyright (c) 2014 The Rust Project Developers

use std::time::Duration;

use crate::{Error, Result, api::BDAddr, winrtble::utils};
use log::{debug, trace, warn};
use tokio::time::timeout;
use windows::{
    Devices::Bluetooth::{
        BluetoothCacheMode, BluetoothConnectionStatus, BluetoothLEDevice,
        BluetoothLEPreferredConnectionParameters,
        GenericAttributeProfile::{
            GattCharacteristic, GattCommunicationStatus, GattDescriptor, GattDeviceService,
            GattDeviceServicesResult, GattSession,
        },
    },
    Foundation::TypedEventHandler,
};

/// Timeout for uncached GATT operations before falling back to cached mode.
/// Some Windows BLE drivers hang indefinitely on uncached requests (see #325).
///
/// Raised from 5 seconds: on the first connection after an unexpected link drop, a *healthy*
/// uncached characteristic query can take well over 5 seconds while Windows re-validates the
/// GATT database. Falling back too eagerly makes things worse rather than better, because the
/// abandoned uncached query keeps holding the device (see `await_or_cancel`) and the cached
/// fallback then blocks behind it.
const GATT_CACHE_TIMEOUT: Duration = Duration::from_secs(12);

/// Bound on a full GATT service query.
///
/// Well above the slowest healthy discovery observed (a couple of seconds). A query still
/// pending after this long is not a slow peripheral; it is the hang described in
/// `await_or_cancel`, and the caller is better off being told so.
const GATT_SERVICES_TIMEOUT: Duration = Duration::from_secs(18);

/// Bound on the cached-mode fallback queries.
///
/// These are answered from the system's cache and are normally instant, but on a device in the
/// hung state they block exactly like the uncached originals, and unbounded they park the
/// caller indefinitely.
const GATT_FALLBACK_TIMEOUT: Duration = Duration::from_secs(10);

/// Awaits a WinRT GATT operation, cancelling it if it exceeds `limit`.
///
/// The Windows Bluetooth service can leave a GATT operation pending indefinitely after an
/// unexpected link drop, with no ATT traffic on the air and no error of its own. A pending
/// operation is worse than a slow one: while it is in flight the service holds the device open
/// process-wide and system-wide, so later attempts against the same device block, or fail with
/// `AccessDenied`/`SharingViolation`, in this process and in others. Cancelling completes the
/// operation, which releases the device and lets a subsequent attempt start from a clean state.
async fn await_or_cancel<T>(
    what: &str,
    op: windows_future::IAsyncOperation<T>,
    limit: Duration,
) -> Result<T>
where
    T: windows::core::RuntimeType + 'static,
{
    match timeout(limit, op.clone().into_future()).await {
        Ok(result) => result.map_err(|e| Error::Other(format!("{what} failed: {e:?}").into())),
        Err(_) => {
            warn!("{what} timed out after {limit:?}, cancelling");
            // Cancel runs on a blocking thread because it is a synchronous call into the same
            // stack that has just failed to complete the operation, and has to be assumed
            // capable of blocking in the same way. Observed doing exactly that, tying up the
            // calling task for as long as the operation itself would have.
            let what_owned = what.to_string();
            tokio::task::spawn_blocking(move || {
                if let Err(e) = op.Cancel() {
                    warn!("{what_owned}: cancel after timeout failed: {e:?}");
                }
            });
            Err(Error::Other(
                format!("{what} timed out after {limit:?} and was cancelled").into(),
            ))
        }
    }
}

pub type ConnectedEventHandler = Box<dyn Fn(bool) + Send>;
pub type MaxPduSizeChangedEventHandler = Box<dyn Fn(u16) + Send>;

pub struct BLEDevice {
    device: BluetoothLEDevice,
    gatt_session: GattSession,
    connection_token: i64,
    pdu_change_token: i64,
    services: Vec<GattDeviceService>,
}

impl BLEDevice {
    pub async fn new(
        address: BDAddr,
        connection_status_changed: ConnectedEventHandler,
        max_pdu_size_changed: MaxPduSizeChangedEventHandler,
    ) -> Result<Self> {
        let async_op = BluetoothLEDevice::FromBluetoothAddressAsync(address.into())
            .map_err(|_| Error::DeviceNotFound)?;
        let device = await_or_cancel("FromBluetoothAddressAsync", async_op, GATT_FALLBACK_TIMEOUT)
            .await
            .map_err(|_| Error::DeviceNotFound)?;

        let async_op = GattSession::FromDeviceIdAsync(&device.BluetoothDeviceId()?)
            .map_err(|_| Error::DeviceNotFound)?;
        let gatt_session = await_or_cancel(
            "GattSession::FromDeviceIdAsync",
            async_op,
            GATT_FALLBACK_TIMEOUT,
        )
        .await
        .map_err(|_| Error::DeviceNotFound)?;

        let connection_status_handler =
            TypedEventHandler::<BluetoothLEDevice, _>::new(move |sender, _| {
                if let Some(sender) = sender.as_ref() {
                    let is_connected = sender
                        .ConnectionStatus()
                        .ok()
                        .map_or(false, |v| v == BluetoothConnectionStatus::Connected);
                    connection_status_changed(is_connected);
                    trace!("state {:?}", sender.ConnectionStatus());
                }
                Ok(())
            });
        let connection_token = device
            .ConnectionStatusChanged(&connection_status_handler)
            .map_err(|_| Error::Other("Could not add connection status handler".into()))?;

        max_pdu_size_changed(gatt_session.MaxPduSize().unwrap());
        let max_pdu_size_changed_handler =
            TypedEventHandler::<GattSession, _>::new(move |sender, _| {
                if let Some(sender) = sender.as_ref() {
                    max_pdu_size_changed(sender.MaxPduSize().unwrap());
                }
                Ok(())
            });
        let pdu_change_token = gatt_session
            .MaxPduSizeChanged(&max_pdu_size_changed_handler)
            .map_err(|_| Error::Other("Could not add max pdu size changed handler".into()))?;

        Ok(BLEDevice {
            device,
            gatt_session,
            connection_token,
            pdu_change_token,
            services: vec![],
        })
    }

    async fn get_gatt_services(
        &self,
        cache_mode: BluetoothCacheMode,
    ) -> Result<GattDeviceServicesResult> {
        let winrt_error = |e| Error::Other(format!("{:?}", e).into());
        let async_op = self
            .device
            .GetGattServicesWithCacheModeAsync(cache_mode)
            .map_err(winrt_error)?;
        let service_result =
            await_or_cancel("get_gatt_services", async_op, GATT_SERVICES_TIMEOUT).await?;
        Ok(service_result)
    }

    pub fn name(&self) -> windows::core::Result<windows::core::HSTRING> {
        self.device.Name()
    }

    pub async fn connect(&self) -> Result<()> {
        if self.is_connected().await? {
            return Ok(());
        }

        let service_result = self.get_gatt_services(BluetoothCacheMode::Uncached).await?;
        let status = service_result.Status().map_err(|_| Error::DeviceNotFound)?;
        utils::to_error(status)
    }

    async fn is_connected(&self) -> Result<bool> {
        let winrt_error = |e| Error::Other(format!("{:?}", e).into());
        let status = self.device.ConnectionStatus().map_err(winrt_error)?;

        Ok(status == BluetoothConnectionStatus::Connected)
    }

    pub async fn get_characteristics(
        service: &GattDeviceService,
    ) -> Result<Vec<GattCharacteristic>> {
        let uncached_op =
            service.GetCharacteristicsWithCacheModeAsync(BluetoothCacheMode::Uncached)?;
        let async_result = match timeout(GATT_CACHE_TIMEOUT, uncached_op.clone().into_future())
            .await
        {
            Ok(result) => result?,
            Err(_) => {
                warn!("Uncached characteristic discovery timed out, falling back to cached mode");
                // Cancel the abandoned query before falling back, or it goes on holding the
                // device open and the cached call below blocks behind it. See `await_or_cancel`
                // for why the cancel itself needs a blocking thread.
                tokio::task::spawn_blocking(move || {
                    if let Err(e) = uncached_op.Cancel() {
                        warn!("cancel of uncached characteristic discovery failed: {e:?}");
                    }
                });
                await_or_cancel(
                    "cached characteristic discovery",
                    service.GetCharacteristicsWithCacheModeAsync(BluetoothCacheMode::Cached)?,
                    GATT_FALLBACK_TIMEOUT,
                )
                .await?
            }
        };

        match async_result.Status() {
            Ok(GattCommunicationStatus::Success) => {
                let results = async_result.Characteristics()?;
                debug!("characteristics {:?}", results.Size());
                Ok(results.into_iter().collect())
            }
            Ok(GattCommunicationStatus::ProtocolError) => Err(Error::Other(
                format!(
                    "get_characteristics for {:?} encountered a protocol error",
                    service
                )
                .into(),
            )),
            Ok(status) => {
                debug!("characteristic read failed due to {:?}", status);
                Ok(vec![])
            }
            Err(e) => Err(Error::Other(
                format!("get_characteristics for {:?} failed: {:?}", service, e).into(),
            )),
        }
    }

    pub async fn get_characteristic_descriptors(
        characteristic: &GattCharacteristic,
    ) -> Result<Vec<GattDescriptor>> {
        let uncached_op =
            characteristic.GetDescriptorsWithCacheModeAsync(BluetoothCacheMode::Uncached)?;
        let async_result = match timeout(GATT_CACHE_TIMEOUT, uncached_op.clone().into_future())
            .await
        {
            Ok(result) => result?,
            Err(_) => {
                warn!("Uncached descriptor discovery timed out, falling back to cached mode");
                tokio::task::spawn_blocking(move || {
                    if let Err(e) = uncached_op.Cancel() {
                        warn!("cancel of uncached descriptor discovery failed: {e:?}");
                    }
                });
                await_or_cancel(
                    "cached descriptor discovery",
                    characteristic.GetDescriptorsWithCacheModeAsync(BluetoothCacheMode::Cached)?,
                    GATT_FALLBACK_TIMEOUT,
                )
                .await?
            }
        };
        let status = async_result.Status();
        if status == Ok(GattCommunicationStatus::Success) {
            let results = async_result.Descriptors()?;
            debug!("descriptors {:?}", results.Size());
            Ok(results.into_iter().collect())
        } else {
            Err(Error::Other(
                format!(
                    "get_characteristic_descriptors for {:?} failed: {:?}",
                    characteristic, status
                )
                .into(),
            ))
        }
    }

    pub fn get_connection_parameters(&self) -> Result<crate::api::ConnectionParameters> {
        let winrt_error = |e| Error::Other(format!("{:?}", e).into());
        let params = self.device.GetConnectionParameters().map_err(winrt_error)?;
        // ConnectionInterval is in units of 1.25ms, convert to microseconds
        let interval_us = (params.ConnectionInterval().map_err(winrt_error)? as u32) * 1250;
        let latency = params.ConnectionLatency().map_err(winrt_error)? as u16;
        // LinkTimeout is in units of 10ms, convert to microseconds
        let supervision_timeout_us = (params.LinkTimeout().map_err(winrt_error)? as u32) * 10_000;
        Ok(crate::api::ConnectionParameters {
            interval_us,
            latency,
            supervision_timeout_us,
        })
    }

    pub fn request_connection_parameters(
        &self,
        preset: crate::api::ConnectionParameterPreset,
    ) -> Result<()> {
        let winrt_error = |e| Error::Other(format!("{:?}", e).into());
        let params = match preset {
            crate::api::ConnectionParameterPreset::Balanced => {
                BluetoothLEPreferredConnectionParameters::Balanced()
            }
            crate::api::ConnectionParameterPreset::ThroughputOptimized => {
                BluetoothLEPreferredConnectionParameters::ThroughputOptimized()
            }
            crate::api::ConnectionParameterPreset::PowerOptimized => {
                BluetoothLEPreferredConnectionParameters::PowerOptimized()
            }
        }
        .map_err(winrt_error)?;
        let result = self
            .device
            .RequestPreferredConnectionParameters(&params)
            .map_err(winrt_error)?;
        let status = result.Status().map_err(winrt_error)?;
        // BluetoothLEPreferredConnectionParametersRequestStatus:
        //   Unspecified = 0, Success = 1, DeviceNotAvailable = 2, AccessDenied = 3
        match status.0 {
            1 => Ok(()),
            2 | 3 => Err(Error::NotSupported(format!(
                "request_connection_parameters not supported (status {:?})",
                status
            ))),
            _ => Err(Error::Other(
                format!(
                    "RequestPreferredConnectionParameters failed with status {:?}",
                    status
                )
                .into(),
            )),
        }
    }

    pub async fn discover_services(&mut self) -> Result<&[GattDeviceService]> {
        let winrt_error = |e| Error::Other(format!("{:?}", e).into());
        let service_result = self.get_gatt_services(BluetoothCacheMode::Cached).await?;
        let status = service_result.Status().map_err(winrt_error)?;
        if status == GattCommunicationStatus::Success {
            // We need to convert the IVectorView to a Vec, because IVectorView is not Send and so
            // can't be help past the await point below.
            let services: Vec<_> = service_result
                .Services()
                .map_err(winrt_error)?
                .into_iter()
                .collect();
            self.services = services;
            debug!("services {:?}", self.services.len());
        }
        Ok(self.services.as_slice())
    }
}

impl Drop for BLEDevice {
    fn drop(&mut self) {
        let result = self
            .gatt_session
            .RemoveMaxPduSizeChanged(self.pdu_change_token);
        if let Err(err) = result {
            debug!("Drop: remove_max_pdu_size_changed {:?}", err);
        }

        let result = self
            .device
            .RemoveConnectionStatusChanged(self.connection_token);
        if let Err(err) = result {
            debug!("Drop:remove_connection_status_changed {:?}", err);
        }

        self.services.iter().for_each(|service| {
            if let Err(err) = service.Close() {
                debug!("Drop:remove_gatt_Service {:?}", err);
            }
        });

        // Close the session created in `new`. Left open it outlives this object inside the
        // Windows Bluetooth service, which keeps per-device state alive after the device is
        // gone from this process.
        if let Err(err) = self.gatt_session.Close() {
            debug!("Drop:close_gatt_session {:?}", err);
        }

        let result = self.device.Close();
        if let Err(err) = result {
            debug!("Drop:close {:?}", err);
        }
    }
}
