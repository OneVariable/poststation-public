use rcgen::{Certificate, CertificateParams, IsCa, KeyPair, KeyUsagePurpose, SanType};
use ring::signature::{EcdsaKeyPair, ECDSA_P256_SHA256_ASN1_SIGNING};
use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};

pub fn generate_leaf_cert(
    common_name: &str,
    sans: Vec<SanType>,
    ca_cert: &Certificate,
    ca_key: &KeyPair,
) -> (CertificateDer<'static>, PrivateKeyDer<'static>) {
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::NoCa;
    params.use_authority_key_identifier_extension = true;
    params.key_usages.push(KeyUsagePurpose::DigitalSignature);
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, common_name);
    params.subject_alt_names.extend(sans);

    let rng = ring::rand::SystemRandom::new();
    let alg = &rcgen::PKCS_ECDSA_P256_SHA256;
    let pkcs8_bytes = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &rng)
        .or(Err(rcgen::Error::RingUnspecified))
        .expect("Expected to generate leaf certificate");
    let key_pair = rcgen::KeyPair::from_pkcs8_der_and_sign_algo(&pkcs8_bytes.as_ref().into(), alg)
        .expect("Expected to sign leaf key pair");
    let leaf_cert = params
        .signed_by(&key_pair, ca_cert, ca_key)
        .expect("Expected to create leaf certificate");

    let cert = CertificateDer::from_pem_slice(leaf_cert.pem().as_bytes())
        .expect("Expected to decode created leaf cert");
    let key = PrivateKeyDer::from_pem_slice(key_pair.serialize_pem().as_bytes())
        .expect("Expected to decode created leaf cert");

    (cert, key)
}
