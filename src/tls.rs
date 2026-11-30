use anyhow::Result;
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, DnType, IsCa, KeyPair, KeyUsagePurpose,
};
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::ServerConfig;
use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};

pub struct TlsManager {
    ca_cert: Certificate,
    ca_key: KeyPair,
    cache: Mutex<HashMap<String, Arc<ServerConfig>>>,
}

impl TlsManager {
    /// Muat Root CA sedia ada daripada folder `certs/`, atau jana baharu jika belum wujud
    pub fn load_or_create(cert_dir: &str) -> Result<Self> {
        fs::create_dir_all(cert_dir)?;
        let cert_path = Path::new(cert_dir).join("ca.crt");
        let key_path = Path::new(cert_dir).join("ca.key");

        let (ca_cert, ca_key) = if cert_path.exists() && key_path.exists() {
            let cert_pem = fs::read_to_string(&cert_path)?;
            let key_pem = fs::read_to_string(&key_path)?;
            let key_pair = KeyPair::from_pem(&key_pem)?;
            let params = CertificateParams::from_ca_cert_pem(&cert_pem)?;
            let cert = params.self_signed(&key_pair)?;
            (cert, key_pair)
        } else {
            let mut params = CertificateParams::default();
            params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            params.key_usages = vec![
                KeyUsagePurpose::KeyCertSign,
                KeyUsagePurpose::CrlSign,
                KeyUsagePurpose::DigitalSignature,
            ];
            params
                .distinguished_name
                .push(DnType::CommonName, "RustProx Local Root CA");

            let key_pair = KeyPair::generate()?;
            let cert = params.self_signed(&key_pair)?;

            fs::write(&cert_path, cert.pem())?;
            fs::write(&key_path, key_pair.serialize_pem())?;
            (cert, key_pair)
        };

        Ok(Self {
            ca_cert,
            ca_key,
            cache: Mutex::new(HashMap::new()),
        })
    }

    /// Jana (atau ambil dari cache) konfigurasi TLS dinamik bagi domain tertentu
    pub fn server_config_for_host(&self, host: &str) -> Result<Arc<ServerConfig>> {
        if let Some(cfg) = self.cache.lock().unwrap().get(host) {
            return Ok(cfg.clone());
        }

        let mut params = CertificateParams::new(vec![host.to_string()])?;
        params.distinguished_name.push(DnType::CommonName, host);

        let leaf_key = KeyPair::generate()?;
        let leaf_cert = params.signed_by(&leaf_key, &self.ca_cert, &self.ca_key)?;

        let cert_der = leaf_cert.der().clone();
        let key_der = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(leaf_key.serialize_der()));

        let mut config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert_der], key_der)?;

        // Paksa HTTP/1.1 melalui ALPN supaya serasi dengan enjin hyper http1 kita
        config.alpn_protocols = vec![b"http/1.1".to_vec()];

        let arc_cfg = Arc::new(config);
        self.cache
            .lock()
            .unwrap()
            .insert(host.to_string(), arc_cfg.clone());

        Ok(arc_cfg)
    }
}
