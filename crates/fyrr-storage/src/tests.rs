use super::*;
use fyrr_core::config::Config;
use object_store::{
    ObjectStoreExt,
    aws::{AmazonS3Builder, AmazonS3ConfigKey},
    path::Path,
};
#[cfg(feature = "writer-support")]
use {
    fyrr_core::limits::digest, fyrr_core::parse_contract, object_store::ObjectStore, std::sync::Arc,
};
#[test]
fn ec2_metadata_opt_out_preserves_other_credential_sources() {
    use AmazonS3ConfigKey as Key;
    let cases: &[(&[(AmazonS3ConfigKey, &str)], bool)] = &[
        (&[], true),
        (&[(Key::AccessKeyId, "key")], false),
        (&[(Key::SecretAccessKey, "secret")], false),
        (&[(Key::WebIdentityTokenFile, "/token")], true),
        (&[(Key::RoleArn, "role")], true),
        (
            &[
                (Key::WebIdentityTokenFile, "/token"),
                (Key::RoleArn, "role"),
            ],
            false,
        ),
        (&[(Key::ContainerCredentialsRelativeUri, "/task")], false),
        (
            &[(Key::ContainerCredentialsFullUri, "http://container")],
            true,
        ),
        (&[(Key::ContainerAuthorizationTokenFile, "/token")], true),
        (
            &[
                (Key::ContainerCredentialsFullUri, "http://container"),
                (Key::ContainerAuthorizationTokenFile, "/token"),
            ],
            false,
        ),
        (&[(Key::SkipSignature, "true")], false),
        (&[(Key::SkipSignature, "false")], true),
    ];
    for (options, expected) in cases {
        let mut builder = AmazonS3Builder::new().with_bucket_name("credentials");
        for (key, value) in *options {
            builder = builder.with_config(*key, *value);
        }
        assert_eq!(
            uses_instance_credentials(&builder),
            *expected,
            "{options:?}"
        );
    }
    // A malformed explicit source must retain its configuration error instead
    // of being mistaken for a disabled instance-profile fallback.
    assert!(
        AmazonS3Builder::new()
            .with_bucket_name("credentials")
            .with_access_key_id("key")
            .build()
            .is_err()
    );
}

#[tokio::test]
async fn namespaces_are_listed_in_name_order_within_every_prefix_up_to_the_limit() {
    let store = object_store::memory::InMemory::new();
    let root = Path::from("fyrr");
    for name in ["beta", "alpha-2", "alpha-1", "gamma"] {
        store
            .put(
                &root.clone().join("namespaces").join(name).join("head.json"),
                "{}".into(),
            )
            .await
            .unwrap();
    }
    // An object beside the namespaces is no namespace.
    store
        .put(&root.clone().join("namespaces").join("stray"), "{}".into())
        .await
        .unwrap();
    let list = |prefixes: &'static [&'static str]| {
        let (store, root) = (&store, &root);
        async move {
            match common_namespace_prefix(prefixes) {
                Some(prefix) => list_namespaces(store, root, prefix, None).await,
                None => Ok(Vec::new()),
            }
        }
    };
    assert_eq!(
        list(&[]).await.unwrap(),
        ["alpha-1", "alpha-2", "beta", "gamma"]
    );
    assert_eq!(list(&["alpha"]).await.unwrap(), ["alpha-1", "alpha-2"]);
    // Both prefixes apply: a name outside either is never listed.
    assert_eq!(list(&["alpha", "alpha-2"]).await.unwrap(), ["alpha-2"]);
    assert!(list(&["alpha", "b"]).await.unwrap().is_empty());
    // The limit counts the names that match, not those a prefix leaves out.
    let limit = fyrr_core::limits::listing::MAX_NAMESPACES;
    for i in 0..limit {
        store
            .put(
                &root
                    .clone()
                    .join("namespaces")
                    .join(format!("n{i}"))
                    .join("head.json"),
                "{}".into(),
            )
            .await
            .unwrap();
    }
    assert_eq!(list(&["n"]).await.unwrap().len(), limit);
    assert_eq!(
        list(&[]).await.unwrap_err(),
        StorageError::TooManyNamespaces
    );
}

/// fyrr takes the prefix of an S3 `storage.uri` as `object_store` spells it;
/// Lance takes the path of the dataset's URI as `url` parses it and
/// `object_store` decodes it (`ObjectStoreProvider::extract_path`). The
/// configuration accepts exactly the prefixes both read as the same key; its
/// pattern copies the rules of both crates, and either can change them.
#[test]
fn the_configuration_accepts_an_s3_prefix_both_parsers_read_alike() {
    let mut segments: Vec<String> = (0..=0x7f_u8)
        .map(char::from)
        .flat_map(|c| {
            [
                format!("{c}"),
                format!("{c}x"),
                format!("x{c}"),
                format!("x{c}x"),
            ]
        })
        .collect();
    for segment in [
        "", ".", "..", "...", "....", ".x", "x.", "..x", "x..", ". ", " .", "x/", "/x", "x//x",
        "%", "%2", "%2e", "%2E%2e", ".%2e", "%2f", "%41", "%20", "%zz", "%25", "%ff", "%C5%BE",
        "ü", "xžx", "中文", "e\u{301}", "\u{a0}", "\u{85}", "\u{feff}", "\u{ff0f}", "😀",
    ] {
        segments.push(segment.to_owned());
    }
    let mut loaded = fyrr_core::config::parse(concat!(
        "[namespace]\nname='acme'\n",
        "[storage]\nuri='s3://prefixes'\n",
        "[embedding]\nendpoint='https://embed.invalid'\n",
    ))
    .unwrap();
    let mut wrong = Vec::new();
    for segment in &segments {
        for prefix in [
            segment.clone(),
            format!("{segment}/x"),
            format!("x/{segment}"),
            format!("x/{segment}/x"),
            format!("{segment}/"),
            format!("{segment}//"),
            format!("x/{segment}///"),
        ] {
            loaded.config.storage.uri = format!("s3://prefixes/{prefix}");
            let accepts = !loaded
                .validate()
                .iter()
                .any(|issue| issue.to_string().starts_with("error: storage.uri"));
            let ours = Path::from(prefix.as_str())
                .join("namespaces")
                .join("acme")
                .join("dataset.lance");
            let lances = url::Url::parse(&dataset_uri(&loaded.config))
                .ok()
                .and_then(|uri| Path::from_url_path(uri.path()).ok());
            if accepts != (lances.as_ref() == Some(&ours)) {
                wrong.push(format!(
                    "{prefix:?}: accepts {accepts}, {ours:?}, {lances:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// A call on a runtime other than the one `hold_stores` names keeps no S3
/// store, as no call of the reader does, which opens a namespace on one
/// runtime and serves it on another: each builds its own, so no connection
/// outlives the runtime that drives it.
#[tokio::test]
async fn a_process_that_does_not_hold_stores_keeps_none() {
    let config = fyrr_core::config::parse(concat!(
        "[namespace]\nname='unheld'\n",
        "[storage]\nuri='s3://unheld'\nendpoint='http://127.0.0.1:9'\nallow_http=true\n",
        "[embedding]\nendpoint='https://embed.invalid'\n",
    ))
    .unwrap()
    .config;
    for _ in 0..2 {
        namespace_store(&config).unwrap();
    }
    assert!(
        !STORES
            .lock()
            .unwrap()
            .iter()
            .any(|(inputs, ..)| inputs.bucket == "unheld")
    );
}

/// A held store serves the runtime that `hold_stores` names, for the same
/// inputs, until it is older than its age limit; any other runtime builds its
/// own; and a slower build held after it does not replace it. The store of
/// unopened namespaces is held apart, per runtime. One test: a process names
/// one runtime.
#[cfg(feature = "writer-support")]
#[test]
fn a_held_store_serves_its_runtime_until_its_age_and_is_not_replaced() {
    use std::sync::atomic::Ordering;
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
    };
    let (holding, other) = (runtime(), runtime());
    hold_stores(holding.handle().id());
    let config = fyrr_core::config::parse(
        "[namespace]\nname='held'\n[storage]\nuri='s3://held'\n\
         endpoint='http://127.0.0.1:9'\nallow_http=true\n\
         [embedding]\nendpoint='https://embed.invalid'\n",
    )
    .unwrap()
    .config;
    let store =
        |on: &tokio::runtime::Runtime| on.block_on(async { s3_store(&config, false).unwrap().0 });
    let first = store(&holding);
    assert!(
        Arc::ptr_eq(&first, &store(&holding)),
        "reused on its runtime"
    );
    assert!(
        !Arc::ptr_eq(&first, &store(&other)),
        "another runtime builds its own"
    );

    // Reads of unopened namespaces keep one store per runtime, not the
    // process's: on a runtime that holds none too, and an open there builds its own.
    let unopened = |on: &tokio::runtime::Runtime| {
        on.block_on(async {
            let holder = Holder::Unopened(tokio::runtime::Handle::current().id());
            unopened_store(&config).unwrap();
            let held: Vec<_> = STORES
                .lock()
                .unwrap()
                .iter()
                .filter(|(inputs, .., by)| inputs.bucket == "held" && *by == holder)
                .inspect(|(inputs, ..)| assert_eq!(inputs.options["aws_read_timeout"], "5s"))
                .map(|(_, built, ..)| built.clone())
                .collect();
            assert_eq!(held.len(), 1, "one store per runtime");
            held[0].clone()
        })
    };
    let on_other = unopened(&other);
    assert!(
        Arc::ptr_eq(&on_other, &unopened(&other)),
        "reused on its runtime"
    );
    assert!(
        !Arc::ptr_eq(&on_other, &store(&other)),
        "an open builds its own"
    );
    let on_holding = unopened(&holding);
    assert!(!Arc::ptr_eq(&on_holding, &on_other), "per runtime");
    assert!(
        !Arc::ptr_eq(&on_holding, &first),
        "apart from the process's"
    );
    assert!(
        Arc::ptr_eq(&first, &store(&holding)),
        "the process's still held"
    );

    // A build that started before the held one, held after it, is let go.
    let held = STORES
        .lock()
        .unwrap()
        .iter()
        .find(|(inputs, .., by)| inputs.bucket == "held" && *by == Holder::Process)
        .map(|(inputs, ..)| StoreInputs {
            bucket: inputs.bucket.clone(),
            options: inputs.options.clone(),
            env: inputs.env.clone(),
        })
        .unwrap();
    let slower = Arc::new((*first).clone());
    let kept = hold_store(Holder::Process, held, slower, store_clock()).unwrap();
    assert!(
        Arc::ptr_eq(&first, &kept),
        "a slower build replaced a held store"
    );

    // At its age limit the store is built again, and the new one is held.
    STORE_CLOCK_SKEW.store(STORE_MAX_AGE.as_secs(), Ordering::Relaxed);
    let renewed = store(&holding);
    STORE_CLOCK_SKEW.store(0, Ordering::Relaxed);
    assert!(!Arc::ptr_eq(&first, &renewed), "an expired store served");
    STORE_CLOCK_SKEW.store(STORE_MAX_AGE.as_secs(), Ordering::Relaxed);
    assert!(
        Arc::ptr_eq(&renewed, &store(&holding)),
        "the new store is held"
    );
    STORE_CLOCK_SKEW.store(0, Ordering::Relaxed);

    // A reader's store on the same runtime is another one.
    let reader = holding.block_on(async { s3_store(&config, true).unwrap().0 });
    assert!(!Arc::ptr_eq(&reader, &store(&holding)));
}

/// A configuration of namespace `held` at `uri`, and at `endpoint` if given.
fn located(uri: &str, endpoint: Option<&str>) -> Config {
    let endpoint = endpoint.map_or(String::new(), |endpoint| format!("endpoint='{endpoint}'\n"));
    fyrr_core::config::parse(&format!(
        "[namespace]\nname='held'\n[storage]\nuri='{uri}'\n{endpoint}\
         [embedding]\nendpoint='http://127.0.0.1:9/v1'\n"
    ))
    .unwrap()
    .config
}

/// The location is what the store client resolves, after the environment: an
/// `AWS_ENDPOINT_URL_S3` the client prefers to the configured endpoint, and the
/// account it signs as, which on a shared endpoint can select another bucket.
/// The account is digested, never named.
#[test]
fn a_location_is_the_target_and_account_the_store_client_resolves() {
    let config = located("s3://bucket/prefix", Some("https://a.example"));
    let at = |config: &Config, env: &dyn fyrr_core::config::Environment, aws: &[(&str, &str)]| {
        let aws = aws
            .iter()
            .map(|(key, value)| (key.into(), value.into()))
            .collect();
        location_in(config, env, aws).unwrap()
    };
    let none = |_: &str| None;
    let plain = at(&config, &none, &[]);
    assert_eq!(plain, at(&config, &none, &[]));
    assert_ne!(
        plain,
        at(
            &config,
            &none,
            &[("AWS_ENDPOINT_URL_S3", "https://b.example")]
        ),
        "the endpoint the client prefers"
    );
    let signed = |id: &str, secret: &str| {
        at(
            &config,
            &none,
            &[("AWS_ACCESS_KEY_ID", id), ("AWS_SECRET_ACCESS_KEY", secret)],
        )
    };
    let (one, two) = (
        signed("AKIAKEYONE", "secret-one"),
        signed("AKIAKEYTWO", "secret-two"),
    );
    assert_ne!(one, two, "two accounts on one endpoint");
    assert_ne!(one, plain);
    // Static keys of the configuration, resolved from its environment.
    let keyed = fyrr_core::config::parse(
        "[namespace]\nname='held'\n[storage]\nuri='s3://bucket/prefix'\n\
         endpoint='https://a.example'\naccess_key_id={ env = 'KEY_ID' }\n\
         secret_access_key={ env = 'KEY_SECRET' }\n\
         [embedding]\nendpoint='http://127.0.0.1:9/v1'\n",
    )
    .unwrap()
    .config;
    let account = |id: &'static str| {
        move |name: &str| {
            Some(match name {
                "KEY_ID" => id.to_owned(),
                _ => "configured-secret".to_owned(),
            })
        }
    };
    let (three, four) = (
        at(&keyed, &account("AKIAKEYTHREE"), &[]),
        at(&keyed, &account("AKIAKEYFOUR"), &[]),
    );
    assert_ne!(three, four);
    for location in [&one, &two, &three, &four] {
        for raw in ["AKIAKEY", "secret-", "configured-secret"] {
            assert!(!location.contains(raw), "{location}");
        }
    }
    // A local store is its root directory.
    assert_ne!(
        at(&located("file:///srv/one", None), &none, &[]),
        at(&located("file:///srv/two", None), &none, &[])
    );
}

/// The location of an S3 namespace whose endpoint carries a password, with
/// these `AWS_` variables.
fn s3_location(aws: &[(&str, &str)]) -> String {
    let config = located(
        "s3://bucket/prefix",
        Some("https://user:pass-word@a.example"),
    );
    let aws = aws
        .iter()
        .map(|(key, value)| (key.into(), value.into()))
        .collect();
    location_in(&config, &|_: &str| None, aws).unwrap()
}

/// The location keeps no input: no key, secret, password or path.
fn keeps_none(location: &str) {
    for raw in [
        "AKIAKEY",
        "secret-one",
        "pass-word",
        "proxy-pass",
        "/var/run",
    ] {
        assert!(!location.contains(raw), "{location}");
    }
}

/// Signed and anonymous access with one static key, two container
/// authorization tokens, and a proxy: each pair is two locations, and neither
/// keeps an input.
#[test]
fn another_signature_token_or_proxy_is_another_location() {
    let key = [
        ("AWS_ACCESS_KEY_ID", "AKIAKEYONE"),
        ("AWS_SECRET_ACCESS_KEY", "secret-one"),
    ];
    let token = |file| {
        [
            (
                "AWS_CONTAINER_CREDENTIALS_FULL_URI",
                "http://169.254.170.23/v1/credentials",
            ),
            ("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", file),
        ]
    };
    let proxy = [(
        "AWS_PROXY_URL",
        "http://proxy-user:proxy-pass@proxy.example:3128",
    )];
    for (case, one, other) in [
        (
            "anonymous",
            &key[..],
            &[key[0], key[1], ("AWS_SKIP_SIGNATURE", "true")][..],
        ),
        (
            "container token",
            &token("/var/run/one")[..],
            &token("/var/run/two")[..],
        ),
        ("proxy", &[][..], &proxy[..]),
    ] {
        let (one, other) = (s3_location(one), s3_location(other));
        assert_ne!(one, other, "{case}");
        keeps_none(&one);
        keeps_none(&other);
    }
}

/// The location of a namespace is computed once per configuration (#1072): an
/// equal configuration gets it without reading the environment again, and
/// another namespace or other storage settings are computed anew.
#[test]
fn a_namespace_location_is_computed_once_per_configuration() {
    let config = |name: &str, endpoint: &str| {
        fyrr_core::config::parse(&format!(
            "[namespace]\nname='{name}'\n[storage]\nuri='s3://located-once'\n\
             endpoint='{endpoint}'\n[embedding]\nendpoint='http://127.0.0.1:9/v1'\n"
        ))
        .unwrap()
        .config
    };
    let computed = || super::stores::LOCATIONS_COMPUTED.with(std::cell::Cell::get);
    let before = computed();
    let first = namespace_location(&config("located-once", "https://one.example")).unwrap();
    let again = namespace_location(&config("located-once", "https://one.example")).unwrap();
    assert_eq!(first, again);
    assert_eq!(
        computed() - before,
        1,
        "an equal configuration was computed again"
    );
    let moved = namespace_location(&config("located-once", "https://two.example")).unwrap();
    let other = namespace_location(&config("located-twice", "https://one.example")).unwrap();
    assert_eq!(computed() - before, 3);
    assert_ne!(first, moved);
    assert_ne!(first, other);
}

/// A root that is no UTF-8 is keyed by its bytes.
#[test]
fn a_root_that_is_no_utf8_has_a_location() {
    let none = |_: &str| None;
    let at = |uri| location_in(&located(uri, None), &none, Vec::new()).unwrap();
    assert_ne!(at("file:///srv/%FF"), at("file:///srv/%FE"));
}

/// The proxy variables the store's HTTP client reads are among its inputs,
/// beside the `AWS_` ones; others are not.
#[test]
fn the_proxy_variables_are_inputs_of_the_store_client() {
    let vars = [
        "PATH",
        "HTTPS_PROXY",
        "https_proxy",
        "HTTP_PROXY",
        "http_proxy",
        "ALL_PROXY",
        "all_proxy",
        "NO_PROXY",
        "no_proxy",
        "AWS_REGION",
        "HOME",
    ]
    .map(|name| (name.into(), "value".into()));
    let kept: Vec<String> = client_variables(vars.into_iter())
        .into_iter()
        .map(|(name, _)| name.into_string().unwrap())
        .collect();
    assert_eq!(
        kept,
        [
            "ALL_PROXY",
            "AWS_REGION",
            "HTTPS_PROXY",
            "HTTP_PROXY",
            "NO_PROXY",
            "all_proxy",
            "http_proxy",
            "https_proxy",
            "no_proxy",
        ]
    );
    // A proxy variable is not given to the S3 builder, which reads `AWS_` ones.
    let inputs = StoreInputs {
        bucket: "bucket".into(),
        options: Default::default(),
        env: vec![("HTTPS_PROXY".into(), "http://proxy.example:3128".into())],
    };
    assert!(s3_builder(&inputs).is_ok());
}

/// The key of an S3 store is the digest of its inputs: each field of
/// `StoreInputs` changes it, and the location follows it.
#[test]
fn the_location_is_bound_to_the_store_inputs() {
    let inputs = StoreInputs {
        bucket: "bucket".into(),
        options: [("aws_region".to_owned(), "eu-central-1".to_owned())].into(),
        env: vec![("AWS_PROFILE".into(), "one".into())],
    };
    let base = inputs.digest();
    let mut bucket = inputs.clone();
    bucket.bucket = "other".into();
    let mut options = inputs.clone();
    options.options.insert("allow_http".into(), "true".into());
    let mut env = inputs.clone();
    env.env
        .push(("HTTPS_PROXY".into(), "http://proxy.example".into()));
    for changed in [bucket, options, env] {
        assert_ne!(base, changed.digest());
    }
    // The location of a configuration is that of its store inputs.
    let config = located("s3://bucket/prefix", None);
    let none = |_: &str| None;
    let at = |aws: Vec<(std::ffi::OsString, std::ffi::OsString)>| {
        (
            location_in(&config, &none, aws.clone()).unwrap(),
            s3_inputs(&config, &none, aws, false).unwrap().digest(),
        )
    };
    let (one, one_inputs) = at(Vec::new());
    let (two, two_inputs) = at(vec![("HTTPS_PROXY".into(), "http://proxy.example".into())]);
    assert_ne!(one_inputs, two_inputs);
    assert_ne!(one, two);
}

/// Only a client of the reader ends a response that goes silent, and an
/// operator's `AWS_READ_TIMEOUT` applies to every client as it is.
#[test]
fn only_the_reader_ends_a_silent_response() {
    let timeout = |set: Option<&str>, reader| {
        let config = located("s3://bucket/prefix", None);
        let env = |name: &str| {
            set.filter(|_| name == "AWS_READ_TIMEOUT")
                .map(str::to_owned)
        };
        let aws = set.map(|value| ("AWS_READ_TIMEOUT".into(), value.into()));
        let inputs = s3_inputs(&config, &env, aws.into_iter().collect(), reader).unwrap();
        let key = object_store::ClientConfigKey::ReadTimeout;
        (s3_builder(&inputs).unwrap()).get_config_value(&AmazonS3ConfigKey::Client(key))
    };
    assert_eq!(timeout(None, true).as_deref(), Some("5s"));
    assert_eq!(timeout(None, false), None);
    for reader in [true, false] {
        assert_eq!(timeout(Some("20s"), reader).as_deref(), Some("20s"));
    }
}

/// Two namespaces of one store are two locations.
#[test]
fn the_namespace_is_part_of_the_location() {
    let none = |_: &str| None;
    let named = |name: &str| {
        let mut config = located("s3://bucket/prefix", None);
        config.namespace.name = name.into();
        location_in(&config, &none, Vec::new()).unwrap()
    };
    assert_ne!(named("one"), named("two"));
}

/// Each GET of a store: whether it was a HEAD, and its `If-None-Match`.
#[cfg(feature = "writer-support")]
type Gets = Arc<std::sync::Mutex<Vec<(bool, Option<String>)>>>;

/// A store whose e-tag is a digest of the bytes, as S3's MD5 e-tag of a plain
/// upload is: the same bytes written again have the same e-tag. It answers
/// `If-None-Match` unless `ignores`, and records the condition of every GET.
#[cfg(feature = "writer-support")]
fn content_tagged(ignores: bool) -> (Arc<dyn ObjectStore>, Gets) {
    let gets = Gets::default();
    let store = hooked::Hooked::new(Arc::new(object_store::memory::InMemory::new())).on_get({
        let gets = gets.clone();
        move |inner, location, options| {
            (gets.lock().unwrap()).push((options.head, options.if_none_match.clone()));
            async move {
                use futures::StreamExt;
                let result = inner.get(&location).await?;
                let mut meta = result.meta.clone();
                let bytes = result.bytes().await?;
                meta.e_tag = Some(format!("\"{}\"", digest(&bytes)));
                if !ignores {
                    options.check_preconditions(&meta)?;
                }
                Ok(object_store::GetResult {
                    range: 0..bytes.len() as u64,
                    payload: object_store::GetResultPayload::Stream(
                        futures::stream::once(async move { Ok(bytes) }).boxed(),
                    ),
                    meta,
                    attributes: Default::default(),
                    extensions: Default::default(),
                })
            }
        }
    });
    (Arc::new(store), gets)
}

/// A held body is read again in one GET, never a HEAD, conditional on the
/// e-tag of the response that carried it: storage's answer, not a listing's,
/// decides whether the held body is still what is stored.
#[cfg(feature = "writer-support")]
#[tokio::test]
async fn a_held_object_is_read_again_in_one_get_keyed_by_the_e_tag_of_its_read() {
    use fyrr_core::publication::ServingHead;
    let base: ServingHead = parse_contract(
        &std::fs::read(crate::repo().join("fixtures/contracts/serving-head/head.json")).unwrap(),
    )
    .unwrap();
    let version = |n: u64| {
        let mut head = base.clone();
        head.identity.generation = n;
        head
    };
    let path = Path::from("held/head.json");
    let write = async |store: &dyn ObjectStore, n: u64| {
        store
            .put(&path, fyrr_core::write_contract(&version(n)).into())
            .await
            .unwrap();
    };
    let generation = |held: &Held<ServingHead>| held.value.identity.generation;
    for ignores in [false, true] {
        let (store, gets) = content_tagged(ignores);
        let store = store.as_ref();
        write(store, 1).await;
        let mut held = Held::<ServingHead>::read(store, &path).await.unwrap();
        let first = held.e_tag.clone();
        assert!(first.is_some());
        assert_eq!(generation(&held), 1);
        // Unchanged: storage answers 304 and the held body stays, or a store that
        // ignores the condition answers with the same object.
        held.again(store, &path).await.unwrap();
        assert_eq!((generation(&held), &held.e_tag), (1, &first));
        // Replaced: the new body and its e-tag.
        write(store, 2).await;
        held.again(store, &path).await.unwrap();
        assert_eq!(generation(&held), 2);
        assert_ne!(held.e_tag, first);
        // Replaced, then back to the bytes read: the same e-tag, and the same body.
        let second = held.e_tag.clone();
        write(store, 3).await;
        write(store, 2).await;
        held.again(store, &path).await.unwrap();
        assert_eq!((generation(&held), &held.e_tag), (2, &second));
        // Deleted and created again under the same key with other bytes.
        store.delete(&path).await.unwrap();
        write(store, 4).await;
        held.again(store, &path).await.unwrap();
        assert_eq!(generation(&held), 4);
        // Deleted: it fails as a plain GET does.
        store.delete(&path).await.unwrap();
        assert_eq!(
            held.again(store, &path).await,
            Err(StorageError::StorageUnavailable)
        );
        assert_eq!(generation(&held), 4, "a failed read keeps what was held");
        // Without an e-tag, a plain GET.
        write(store, 5).await;
        let mut untagged = Held {
            value: version(1),
            e_tag: None,
        };
        untagged.again(store, &path).await.unwrap();
        assert_eq!(generation(&untagged), 5);
        assert!(untagged.e_tag.is_some());
        // One request a read, never a HEAD; each conditional on the e-tag of the
        // read before it, the first and the untagged one on none.
        let gets = gets.lock().unwrap().clone();
        let tag = |n: u64| {
            Some(format!(
                "\"{}\"",
                digest(&fyrr_core::write_contract(&version(n)))
            ))
        };
        assert_eq!(
            gets,
            [
                (false, None),
                (false, tag(1)),
                (false, tag(1)),
                (false, tag(2)),
                (false, tag(2)),
                (false, tag(4)),
                (false, None),
            ],
            "ignores: {ignores}"
        );
    }
}

/// A listing shows the object a body was read from only by the e-tag of that
/// read: not by its time, size or version, and never without an e-tag.
#[cfg(feature = "writer-support")]
#[test]
fn a_listing_shows_the_read_object_only_by_its_e_tag() {
    let listed = |e_tag: Option<&str>| object_store::ObjectMeta {
        location: Path::from("held/head.json"),
        last_modified: chrono::DateTime::UNIX_EPOCH,
        size: 1,
        e_tag: e_tag.map(Into::into),
        version: Some("v".into()),
    };
    let held = |e_tag: Option<&str>| Held {
        value: (),
        e_tag: e_tag.map(Into::into),
    };
    assert!(held(Some("a")).listed_as(&listed(Some("a"))));
    let mut later = listed(Some("a"));
    later.last_modified = chrono::DateTime::UNIX_EPOCH + chrono::TimeDelta::seconds(1);
    later.size = 2;
    later.version = None;
    assert!(held(Some("a")).listed_as(&later));
    assert!(!held(Some("a")).listed_as(&listed(Some("b"))));
    assert!(!held(Some("a")).listed_as(&listed(None)));
    assert!(!held(None).listed_as(&listed(None)));
    assert!(!held(None).listed_as(&listed(Some("a"))));
}

/// A deletion file is named as Lance names it, by its own path when it has
/// one; a deletion vector held inline in the manifest has no file.
#[cfg(feature = "writer-support")]
#[test]
fn fragment_paths_name_deletion_files_as_lance_does() {
    use lance_table::format::{DataFile, DeletionFile, DeletionFileType, Fragment};
    let deletion = |path: Option<&str>, inline: Option<&'static [u8]>| DeletionFile {
        read_version: 7,
        id: 3,
        file_type: DeletionFileType::Array,
        num_deleted_rows: Some(1),
        base_id: None,
        path: path.map(str::to_owned),
        inline: inline.map(axum::body::Bytes::from_static),
    };
    let mut derived = Fragment::new(1);
    derived.files = vec![DataFile::new_legacy_from_fields("one.lance", vec![0], None)];
    derived.deletion_file = Some(deletion(None, None));
    let mut named = Fragment::new(2);
    named.deletion_file = Some(deletion(Some("_deletions/named.arrow"), None));
    let mut inline = Fragment::new(4);
    inline.files = vec![DataFile::new_legacy_from_fields(
        "four.lance",
        vec![0],
        None,
    )];
    inline.deletion_file = Some(deletion(None, Some(&[1, 2, 3])));
    assert_eq!(
        fragment_paths(&[derived, named, inline]),
        [
            "_deletions/1-7-3.arrow",
            "_deletions/named.arrow",
            "data/four.lance",
            "data/one.lance",
        ]
        .map(str::to_owned)
        .into(),
    );
}

/// `<prefix>:<hex>` of the HMAC-SHA256 under `key` of the scheme name, `scope`,
/// `domain` and `value`, each framed by its length as a big-endian `u64`:
/// the published hashing scheme, written apart from [`Hasher`].
fn framed(key: &str, scope: &str, prefix: &str, domain: &str, value: &str) -> String {
    use hmac::{KeyInit, Mac};
    let mut mac = hmac::Hmac::<sha2::Sha256>::new_from_slice(key.as_bytes()).unwrap();
    for part in ["fyrr-hmac-2", scope, domain, value] {
        mac.update(&(part.len() as u64).to_be_bytes());
        mac.update(part.as_bytes());
    }
    format!("{prefix}:{}", hex::encode(mac.finalize().into_bytes()))
}

/// Generated values hashed under several keys, in several namespaces and
/// kinds, each string also split three ways into namespace, kind and value
/// (`("ab", "c")` and `("a", "bc")`): no two inputs share a MAC, whatever key,
/// scope, kind or value differs, a hash is the same from a fresh and from a
/// reused hasher, and every hash is the framed HMAC of the published scheme.
/// The API-key hashes are the same MAC in domains of their own, the stdio
/// subject is the `key` hash of its trimmed, lowercased user, and a cursor
/// signature verifies only for its own kind, value and namespace.
#[test]
fn every_hashed_input_has_its_own_framed_mac() {
    use std::collections::HashMap;
    // Variables of this process with distinct values stand for distinct keys.
    let mut keys: Vec<(String, String)> = std::env::vars()
        .filter(|(name, value)| !value.is_empty() && fyrr_core::config::valid_env_name(name))
        .collect();
    keys.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
    keys.dedup_by(|a, b| a.1 == b.1);
    keys.truncate(4);
    assert!(keys.len() >= 2, "two distinct keys: {keys:?}");
    let base = fyrr_core::config::parse(
        "[namespace]\nname='acme'\n[storage]\nuri='s3://bucket'\n\
         [embedding]\nendpoint='https://embed.invalid'\n",
    )
    .unwrap()
    .config;
    // The stdio subject, without and with a user.
    let mut stdio = base.clone();
    stdio.identity.hashing_key = Some(fyrr_core::config::SecretRef {
        env: keys[0].0.clone(),
    });
    assert_eq!(stdio_principal(&stdio).unwrap(), None);
    stdio.identity.stdio_user = Some("  Alice@Example.TEST ".into());
    assert_eq!(
        stdio_principal(&stdio).unwrap(),
        Some(hash_principal(&stdio, "key", "alice@example.test").unwrap())
    );
    // A cursor signature verifies for its own kind, value and namespace only.
    let signed = hash_principal(&stdio, "cursor", "page").unwrap();
    let signature = hex::decode(&signed["cursor:".len()..]).unwrap();
    assert_eq!(verify_hash(&stdio, "cursor", "page", &signature), Ok(()));
    let mut elsewhere = stdio.clone();
    elsewhere.namespace.name = "other".into();
    for (config, kind, value) in [
        (&stdio, "cursor", "other"),
        (&stdio, "key", "page"),
        (&elsewhere, "cursor", "page"),
    ] {
        assert_eq!(
            verify_hash(config, kind, value, &signature),
            Err(StorageError::StaleCursor)
        );
    }
    let mut rng = fyrr_test_support::testgen::Rng::new(1237);
    // The input of each MAC: key variable, scope, domain, value.
    let mut seen: HashMap<String, [String; 4]> = HashMap::new();
    for case in 0..1_500 {
        let (variable, key) = rng.pick(&keys).clone();
        let mut config = base.clone();
        config.identity.hashing_key = Some(fyrr_core::config::SecretRef {
            env: variable.clone(),
        });
        let joined = rng.text(12);
        let mut splits: Vec<[String; 3]> = Vec::new();
        for _ in 0..3 {
            let mut at = [rng.index(joined.len() + 1), rng.index(joined.len() + 1)];
            at.sort_unstable();
            let [first, second] = at.map(|at| joined.floor_char_boundary(at));
            splits.push([
                joined[..first].to_owned(),
                joined[first..second].to_owned(),
                joined[second..].to_owned(),
            ]);
        }
        let kind = (*rng.pick(&["key", "usr", "grp", "tok", "cursor"])).to_owned();
        splits.push([
            rng.pick(&["acme", "acme2", ""]).to_string(),
            kind,
            rng.text(8),
        ]);
        for [scope, domain, value] in splits {
            config.namespace.name.clone_from(&scope);
            // A hasher that hashed another value first.
            let hasher = Hasher::new(&config);
            hasher.principal("grp", "another").unwrap();
            let mut hashes = vec![(
                domain.clone(),
                domain.clone(),
                hash_principal(&config, &domain, &value).unwrap(),
                Some(hasher.principal(&domain, &value).unwrap()),
            )];
            if domain.is_empty() {
                // An API key's hashes, with the value as its secret or name,
                // and the value as a user's key.
                #[cfg(feature = "writer-support")]
                let api_key_hashes = [
                    ("api-key-secret", api_key_subject(&config, &value)),
                    ("api-key-name", api_key_principal(&config, &value)),
                    ("key", hash_principal(&config, "key", &value)),
                ];
                #[cfg(not(feature = "writer-support"))]
                let api_key_hashes = [
                    ("api-key-secret", api_key_subject(&config, &value)),
                    ("key", hash_principal(&config, "key", &value)),
                ];
                for (domain, hash) in api_key_hashes {
                    hashes.push(("key".into(), domain.into(), hash.unwrap(), None));
                }
                assert_eq!(
                    api_key_deployment_hash(&config, &value).unwrap(),
                    api_key_subject_in(&config, "", &value).unwrap(),
                    "case {case}: {value:?}"
                );
            }
            for (prefix, domain, hash, again) in hashes {
                let input = [
                    variable.clone(),
                    scope.clone(),
                    domain.clone(),
                    value.clone(),
                ];
                let context = format!("case {case}: {input:?}");
                let mac = hash.rsplit_once(':').unwrap().1.to_owned();
                if let Some(other) = seen.insert(mac, input.clone())
                    && other != input
                {
                    panic!("{context} has the MAC of {other:?}");
                }
                if let Some(again) = again {
                    assert_eq!(again, hash, "{context}: a hasher used before");
                }
                assert_eq!(
                    hash,
                    framed(&key, &scope, &prefix, &domain, &value),
                    "{context}"
                );
            }
        }
    }
}
