use super::*;
use fyrr_core::envelope::EmbeddingRoles;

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
        assert!(validate(&[], 0, element).is_err());
        assert!(validate(&[1.5e6; 1024], 1024, element).is_err());
        assert!(validate(&[-1e20; 1024], 1024, element).is_err());
        assert!(validate(&[1e-21; 1024], 1024, element).is_err());
        for bad in [f32::NAN, f32::NEG_INFINITY, -1.5e6] {
            let mut late_bad = vec![1.0; 1024];
            late_bad[1023] = bad;
            assert!(validate(&late_bad, 1024, element).is_err());
        }
    }
    assert!(validate(&[1e6; 8192], 8192, DenseElement::F32).is_ok());
}

#[test]
fn a_16_bit_vector_is_checked_at_the_bounds_of_half_rounding() {
    let with = |rest: f32, first: f32| {
        let mut vector = vec![rest; 1536];
        vector[0] = first;
        validate(&vector, 1536, DenseElement::F16)
    };
    // The largest finite half, and the first number that rounds past it.
    assert!(with(0.0, 65_504.0).is_ok());
    assert!(with(0.0, 65_520.0).is_err());
    assert!(with(1.0, -65_520.0).is_err());
    // The smallest half rounds to itself; below half of it a number is zero.
    assert!(with(0.0, 5.97e-8).is_ok());
    assert!(with(0.0, 2e-8).is_err());
    // A negative zero is zero: with only zeros and a number that rounds to
    // zero, the vector is zero once rounded, though its 32-bit norm is normal.
    assert!(with(-0.0, 1e-8).is_err());
    assert!(with(-0.0, 1e-3).is_ok());
    assert!(with(-0.0, -1e-3).is_ok());
    // A number past the last 16-bit one is refused wherever it is.
    let mut late = vec![1.0; 8192];
    late[8191] = 70_000.0;
    assert!(matches!(
        validate(&late, 8192, DenseElement::F16),
        Err(EmbeddingInvalid)
    ));
    assert!(validate(&late, 8192, DenseElement::F32).is_ok());
    // Only the last number is nonzero once rounded: the vector is not zero,
    // and it is once the last number rounds to zero too.
    let mut last = vec![1e-8; 8192];
    last[8191] = 1e-3;
    assert!(validate(&last, 8192, DenseElement::F16).is_ok());
    last[8191] = 1e-8;
    assert!(matches!(
        validate(&last, 8192, DenseElement::F16),
        Err(EmbeddingInvalid)
    ));
    for bad in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
        assert!(with(1.0, bad).is_err());
    }
}

#[test]
fn the_16_bit_check_accepts_what_the_rounded_copy_accepted() {
    // The check before it rounded every number into a new vector first.
    let rounded_copy = |vector: &[f32]| {
        let halves: Vec<_> = vector.iter().copied().map(half::f16::from_f32).collect();
        !(halves.iter().any(|v| !v.is_finite()) || halves.iter().all(|v| *v == half::f16::ZERO))
    };
    let values = [
        0.0, -0.0, 1.0, -1.0, 1e-3, 2e-8, 5.97e-8, 6.1e-5, 65_504.0, 65_519.0, 65_520.0, -65_520.0,
        1e6, -1e6,
    ];
    for &first in &values {
        for &rest in &values {
            let mut vector = vec![rest; 16];
            vector[0] = first;
            let f32_ok = validate(&vector, 16, DenseElement::F32).is_ok();
            assert_eq!(
                validate(&vector, 16, DenseElement::F16).is_ok(),
                f32_ok && rounded_copy(&vector),
                "{first} then {rest}"
            );
        }
    }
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
    let baseline = config.identity();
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
        let profile = config.identity();
        assert_ne!(profile.fingerprint, baseline.fingerprint);
        profile.validate_profile().unwrap();
        config.roles.document.prefix = Some("document: ".into());
        assert_ne!(config.identity().fingerprint, profile.fingerprint);
        config.roles.document.prefix = None;
    }
}
