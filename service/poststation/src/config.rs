pub mod file {
    use serde::{Deserialize, Serialize};
    use std::net::SocketAddr;

    use super::internal::Devices;

    pub fn default_config_str() -> String {
        include_str!("../default-config.toml").into()
    }

    #[derive(Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields, rename_all = "kebab-case")]
    pub struct Config {
        pub apis: Apis,
        pub experimental: Option<Experimental>,
        pub storage: Option<Storage>,
    }

    impl Config {
        pub fn validate(self) -> Result<super::internal::Config, String> {
            let mut cfg = super::internal::Config {
                apis: self.apis.validate()?,
                storage: if let Some(s) = self.storage {
                    s.validate()?
                } else {
                    Default::default()
                },
                devices: Devices::default(),
            };

            if let Some(e) = self.experimental {
                if let Some(h) = cfg.apis.http.as_mut() {
                    h.unsafe_inhibit_cors = e.unsafe_inhibit_cors;
                }

                if let Some(b) = e.allowed_bridges {
                    cfg.devices.allowed_bridges = match b {
                        AllowedBridges::None => super::internal::AllowedBridges::None,
                        AllowedBridges::Any => super::internal::AllowedBridges::Any,
                        AllowedBridges::Specific(vec) => {
                            let mut out = vec![];
                            for v in vec {
                                let Ok(ser) = u64::from_str_radix(&v, 16) else {
                                    return Err(format!("Incorrect Bridge Serial: '{v}', should be 64-bit hex value"));
                                };
                                out.push(ser)
                            }
                            super::internal::AllowedBridges::Specific(out)
                        }
                    }
                }
            } else {
                Default::default()
            }

            Ok(cfg)
        }
    }

    #[derive(Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields, rename_all = "kebab-case")]
    pub struct Experimental {
        #[serde(default)]
        unsafe_inhibit_cors: bool,
        allowed_bridges: Option<AllowedBridges>,
    }

    #[derive(Debug, Serialize, Deserialize)]
    #[serde(rename_all = "kebab-case")]
    pub enum AllowedBridges {
        None,
        Any,
        Specific(Vec<String>),
    }

    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    pub enum StorageMode {
        #[serde(rename = "unlimited")]
        Unlimited,
        #[serde(rename = "fifo-megabytes")]
        FifoMiB(u64),
    }

    #[derive(Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields, rename_all = "kebab-case")]
    pub struct Storage {
        pub tracing: Option<StorageMode>,
        pub endpoints: Option<StorageMode>,
        pub topics_in: Option<StorageMode>,
        pub topics_out: Option<StorageMode>,
        pub logs: Option<StorageMode>,
        pub devices: Option<StorageMode>,
    }

    impl Storage {
        pub fn validate(self) -> Result<super::internal::Storage, String> {
            let mut cfg = super::internal::Storage::default();
            let Storage {
                tracing,
                endpoints,
                topics_in,
                topics_out,
                logs,
                devices,
            } = self;

            if let Some(tracing) = tracing {
                if StorageMode::FifoMiB(0) == tracing {
                    return Err("Cannot set 'tracing' limit to zero".into());
                }
                cfg.tracing = tracing.into();
            }
            if let Some(endpoints) = endpoints {
                if StorageMode::FifoMiB(0) == endpoints {
                    return Err("Cannot set 'endpoints' limit to zero".into());
                }
                cfg.endpoints = endpoints.into();
            }
            if let Some(topics_in) = topics_in {
                if StorageMode::FifoMiB(0) == topics_in {
                    return Err("Cannot set 'topics_in' limit to zero".into());
                }
                cfg.topics_in = topics_in.into();
            }
            if let Some(topics_out) = topics_out {
                if StorageMode::FifoMiB(0) == topics_out {
                    return Err("Cannot set 'topics_out' limit to zero".into());
                }
                cfg.topics_out = topics_out.into();
            }
            if let Some(logs) = logs {
                if StorageMode::FifoMiB(0) == logs {
                    return Err("Cannot set 'logs' limit to zero".into());
                }
                cfg.logs = logs.into();
            }
            if let Some(devices) = devices {
                if StorageMode::FifoMiB(0) == devices {
                    return Err("Cannot set 'devices' limit to zero".into());
                }
                cfg.devices = devices.into();
            }

            Ok(cfg)
        }
    }

    #[derive(Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields, rename_all = "kebab-case")]
    pub struct Apis {
        #[serde(default = "sdk_tcp_default")]
        pub sdk: SdkTcpSocket,
        pub http: Option<HttpSocket>,
    }

    impl Apis {
        pub fn validate(self) -> Result<super::internal::Apis, String> {
            Ok(super::internal::Apis {
                sdk: self.sdk.validate()?,
                http: if let Some(http) = self.http {
                    Some(http.validate()?)
                } else {
                    None
                },
            })
        }
    }

    #[derive(Default, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields, rename_all = "kebab-case")]
    pub enum Security {
        Insecure,
        #[default]
        TlsSelfSigned,
        // #[serde(rename_all = "kebab-case")]
        // TlsCustom {
        //     cert_file: PathBuf,
        //     key_file: PathBuf,
        // },
    }

    #[derive(Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields, rename_all = "kebab-case")]
    pub struct HttpSocket {
        #[serde(default)]
        pub security: Security,
        #[serde(default = "http_listener_default")]
        pub listener: Listener,
    }

    impl HttpSocket {
        pub fn validate(self) -> Result<super::internal::HttpSocket, String> {
            match (&self.security, &self.listener) {
                (Security::TlsSelfSigned, _) => {
                    // This is fine
                }
                // (Security::TlsCustom { .. }, _) => {
                //     // This is fine
                // }
                (Security::Insecure, Listener::LocalOnly { .. }) => {
                    // This is fine
                }
                (Security::Insecure, Listener::Global { .. }) => {
                    // Not fine!
                    return Err(
                        "Invalid Http setting. Refusing to serve globally with 'insecure' setting"
                            .into(),
                    );
                }
            }
            Ok(self.into())
        }
    }

    #[derive(Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields, rename_all = "kebab-case")]
    pub struct SdkTcpSocket {
        #[serde(default)]
        pub security: Security,
        #[serde(default = "sdk_listener_default")]
        pub listener: Listener,
    }

    impl SdkTcpSocket {
        pub fn validate(self) -> Result<super::internal::SdkTcpSocket, String> {
            match (&self.security, &self.listener) {
                (Security::TlsSelfSigned, _) => {
                    // This is fine
                }
                // (Security::TlsCustom { .. }, _) => {
                //     // This is fine
                // }
                (Security::Insecure, Listener::LocalOnly { .. }) => {
                    // This is fine
                }
                (Security::Insecure, Listener::Global { .. }) => {
                    // Not fine!
                    return Err(
                        "Invalid SDK setting. Refusing to serve globally with 'insecure' setting"
                            .into(),
                    );
                }
            }
            Ok(super::internal::SdkTcpSocket {
                security: self.security.into(),
                listener: self.listener.into(),
            })
        }
    }

    #[derive(Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields, rename_all = "kebab-case")]
    pub enum Listener {
        LocalOnly { port: u16 },
        Global { socket_addr: SocketAddr },
    }

    fn sdk_tcp_default() -> SdkTcpSocket {
        SdkTcpSocket {
            security: Security::TlsSelfSigned,
            listener: sdk_listener_default(),
        }
    }

    fn sdk_listener_default() -> Listener {
        Listener::LocalOnly { port: 0xCA7D }
    }

    fn http_listener_default() -> Listener {
        Listener::LocalOnly { port: 4444 }
    }
}

pub mod internal {
    use std::net::SocketAddr;

    #[derive(Default, Debug)]
    pub enum AllowedBridges {
        #[default]
        None,
        Any,
        Specific(Vec<u64>),
    }

    #[derive(Default, Debug)]
    pub struct Devices {
        pub allowed_bridges: AllowedBridges,
    }

    #[derive(Default, Debug)]
    pub struct Config {
        pub apis: Apis,
        pub storage: Storage,
        pub devices: Devices,
    }

    #[derive(Debug)]
    pub enum StorageMode {
        Unlimited,
        FifoMiB(u64),
    }

    impl From<super::file::StorageMode> for StorageMode {
        fn from(value: super::file::StorageMode) -> Self {
            match value {
                super::file::StorageMode::Unlimited => StorageMode::Unlimited,
                super::file::StorageMode::FifoMiB(m) => StorageMode::FifoMiB(m),
            }
        }
    }

    impl Default for Storage {
        fn default() -> Self {
            Self {
                tracing: StorageMode::FifoMiB(32),
                endpoints: StorageMode::FifoMiB(128),
                topics_in: StorageMode::FifoMiB(128),
                topics_out: StorageMode::FifoMiB(128),
                logs: StorageMode::FifoMiB(128),
                devices: StorageMode::FifoMiB(64),
            }
        }
    }

    #[derive(Debug)]
    pub struct Storage {
        pub tracing: StorageMode,
        pub endpoints: StorageMode,
        pub topics_in: StorageMode,
        pub topics_out: StorageMode,
        pub logs: StorageMode,
        pub devices: StorageMode,
    }

    #[derive(Default, Debug)]
    pub struct Apis {
        pub sdk: SdkTcpSocket,
        pub http: Option<HttpSocket>,
    }

    #[derive(Default, Debug)]
    pub enum Security {
        Insecure,
        #[default]
        TlsSelfSigned,
        // TlsCustom {
        //     cert_file: PathBuf,
        //     key_file: PathBuf,
        // },
    }

    impl From<super::file::Security> for Security {
        fn from(value: super::file::Security) -> Self {
            match value {
                super::file::Security::Insecure => Self::Insecure,
                super::file::Security::TlsSelfSigned => Self::TlsSelfSigned,
                // super::file::Security::TlsCustom {
                //     cert_file,
                //     key_file,
                // } => Self::TlsCustom {
                //     cert_file,
                //     key_file,
                // },
            }
        }
    }

    #[derive(Debug)]
    pub struct HttpSocket {
        pub security: Security,
        pub listener: Listener,
        pub unsafe_inhibit_cors: bool,
    }

    impl From<super::file::HttpSocket> for HttpSocket {
        fn from(value: super::file::HttpSocket) -> Self {
            Self {
                security: value.security.into(),
                listener: value.listener.into(),

                // Experimental
                unsafe_inhibit_cors: false,
            }
        }
    }

    #[derive(Debug)]
    pub struct SdkTcpSocket {
        pub security: Security,
        pub listener: Listener,
    }

    impl Default for SdkTcpSocket {
        fn default() -> Self {
            todo!()
        }
    }

    #[derive(Debug)]
    pub enum Listener {
        LocalOnly { port: u16 },
        Global { socket_addr: SocketAddr },
    }

    impl From<super::file::Listener> for Listener {
        fn from(value: super::file::Listener) -> Self {
            match value {
                super::file::Listener::LocalOnly { port } => Self::LocalOnly { port },
                super::file::Listener::Global { socket_addr } => Self::Global { socket_addr },
            }
        }
    }
}
