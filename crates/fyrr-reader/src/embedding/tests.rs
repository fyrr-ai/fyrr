use super::*;

#[test]
fn vectors_must_be_finite_nonzero_and_profile_sized() {
    assert!(validate(&[1.0; 1024], 1024, DenseElement::F16).is_ok());
    assert!(validate(&[0.0; 1024], 1024, DenseElement::F16).is_err());
    assert!(validate(&[f32::NAN; 1024], 1024, DenseElement::F16).is_err());
    assert!(validate(&[f32::INFINITY; 1024], 1024, DenseElement::F16).is_err());
    assert!(validate(&[1.0; 1023], 1024, DenseElement::F16).is_err());
    assert!(validate(&[f32::MAX; 1024], 1024, DenseElement::F16).is_err());
    assert!(validate(&[f32::MIN_POSITIVE; 1024], 1024, DenseElement::F16).is_err());
    assert!(validate(&[1.0; 512], 512, DenseElement::F16).is_ok());
    assert!(validate(&[1.0; 512], 1024, DenseElement::F16).is_err());
}

#[test]
fn a_32_bit_vector_is_checked_as_sent_and_a_16_bit_one_after_rounding() {
    let mut large = vec![1.0; 1024];
    large[0] = 70_000.0;
    assert!(validate(&large, 1024, DenseElement::F16).is_err());
    assert!(validate(&large, 1024, DenseElement::F32).is_ok());
    // Below the smallest 16-bit number, but not zero in 32 bits.
    assert!(validate(&[f32::MIN_POSITIVE; 1024], 1024, DenseElement::F16).is_err());
    // A norm that underflows in 32 bits would make a cosine divide by zero.
    assert!(validate(&[f32::MIN_POSITIVE; 1024], 1024, DenseElement::F32).is_err());
    assert!(validate(&[1e-20; 1024], 1024, DenseElement::F32).is_ok());
    for bad in [f32::NAN, f32::INFINITY, 0.0] {
        assert!(validate(&[bad; 1024], 1024, DenseElement::F32).is_err());
    }
    assert!(validate(&[1.0; 1023], 1024, DenseElement::F32).is_err());
    // A number that could overflow in a distance is refused, whatever the type.
    for element in [DenseElement::F16, DenseElement::F32] {
        assert!(validate(&[1.5e6; 1024], 1024, element).is_err());
        assert!(validate(&[-1e20; 1024], 1024, element).is_err());
    }
    assert!(validate(&[1e6; 8192], 8192, DenseElement::F32).is_ok());
}

#[test]
fn profile_identity_always_records_settings_and_binds_roles() {
    let mut config = fyrr_core::config::parse(
        "[namespace]\nname='profile'\n[storage]\nuri='s3://profile'\n[embedding]\n\
            endpoint='https://cache.invalid'\n",
    )
    .unwrap()
    .config
    .embedding;
    let baseline = identity(&config);
    baseline.validate_profile().unwrap();
    assert_eq!(baseline.settings.roles, EmbeddingRoles::default());
    // The fingerprint of a build that had a prefix for both roles, without one.
    assert_eq!(
        baseline.fingerprint,
        "sha256:153ebedfabc06d487f789189fc0d33b7daa637931185368c4c1d331564ad2187"
    );
    assert_eq!(
        serde_json::to_value(&baseline)
            .unwrap()
            .as_object()
            .unwrap()
            .len(),
        4
    );
    assert_ne!(
        baseline.fingerprint,
        digest(
            serde_json::json!(["BAAI/bge-m3", 1024, "", "exact-utf8"])
                .to_string()
                .as_bytes()
        )
    );
    for dimension in [512, 1024] {
        config.dimensions = dimension;
        config.roles.query.input_type = Some("query".into());
        let profile = identity(&config);
        assert_ne!(profile.fingerprint, baseline.fingerprint);
        profile.validate_profile().unwrap();
        config.roles.document.prefix = Some("document: ".into());
        assert_ne!(identity(&config).fingerprint, profile.fingerprint);
        config.roles.document.prefix = None;
    }
}
