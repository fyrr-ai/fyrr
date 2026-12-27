//! Directory operations through the CLI, HTTP, MCP, Keycloak and RustFS.
use super::hosts::{host_command, publication};
use super::incremental_source::{fixture, publish, publish_initial};
use super::mcp::Mcp;
use super::scim::{OP_TOKEN, SCIM_TOKEN, Service, USER, user};
use super::*;
use reqwest::{Client, Method};
use std::time::Duration;
const GROUP: &str = "urn:ietf:params:scim:schemas:core:2.0:Group";
const EXT: &str = "urn:fyrr:params:scim:schemas:extension:identity:2.0:User";

fn patch(ops: Value) -> Value {
    json!({"schemas":["urn:ietf:params:scim:api:messages:2.0:PatchOp"],"Operations":ops})
}
fn path(resource: &Value, users: bool) -> String {
    format!(
        "/scim/v2/{}/{}",
        if users { "Users" } else { "Groups" },
        resource["id"].as_str().unwrap()
    )
}
fn version(resource: &Value) -> &str {
    resource["meta"]["version"].as_str().unwrap()
}
fn hit_count(client: &mut Mcp) -> usize {
    fixture_hits(client)["structuredContent"]["hits"]
        .as_array()
        .unwrap()
        .len()
}
async fn state(config: &Path) -> ServingHead {
    publication(config).await.0
}

/// The provisioning state that the published directory snapshot names.
async fn scim_state(config: &Path) -> fyrr_core::directory::DirectoryStatePointer {
    super::directory::published(config).await.state.unwrap()
}

/// A change that would take the sealed SCIM state over `identity.max_state_bytes`
/// (16 MiB by default) is refused with a 413, which a provider does
/// not retry, before anything is sealed: what is published stays as it was.
#[tokio::test]
#[ignore = "writer HTTP and local storage; scripts/ci"]
async fn identity_directory_scim_refuses_a_state_over_its_bound_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let service = Service::start(&commit, &root).await;
    // About 0.95 MiB a user: e-mail entries with a long display each.
    let large = |n: usize| {
        let mut user = user(&format!("user{n}@example.test"));
        let emails = user["emails"].as_array_mut().unwrap();
        for at in 1..64 {
            emails.push(
                json!({"value": format!("u{n}-{at}@example.test"), "display": "x".repeat(15_000)}),
            );
        }
        user
    };
    let mut refused = None;
    for n in 0..30 {
        let before = state(&commit).await.identity;
        let response = service
            .client
            .post(format!("{}/scim/v2/Users", service.endpoint))
            .bearer_auth(SCIM_TOKEN)
            .json(&large(n))
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        let body: Value = response.json().await.unwrap();
        if status != 201 {
            // `tooLarge` is no SCIM error type: the status says it.
            assert_eq!((status, &body["status"]), (413, &json!("413")), "{body}");
            assert_eq!(state(&commit).await.identity, before);
            refused = Some(n);
            break;
        }
    }
    // 17 users of 0.95 MiB fit in 16 MiB, the 18th does not.
    assert_eq!(refused, Some(17));

    // Bounds lowered under what is stored: it still opens, and identity
    // publishes go on. Only SCIM changes wait until a bound is raised again.
    drop(service);
    for config in [&worker, &commit] {
        let text = std::fs::read_to_string(config).unwrap();
        assert_eq!(text.matches("[identity]\n").count(), 1);
        let lowered = text.replace_exactly(
            "[identity]\n",
            "[identity]\nmax_state_bytes='1MiB'\nmax_snapshot_bytes='1MiB'\n",
            1,
        );
        std::fs::write(config, lowered).unwrap();
    }
    // The state, over both bounds now, is read; a change waits for a raise.
    let service = Service::start(&commit, &root).await;
    let listed = service
        .request(
            Method::GET,
            "/scim/v2/Users?count=1",
            Value::Null,
            None,
            200,
        )
        .await;
    assert_eq!(listed["totalResults"], 17);
    service
        .request(
            Method::POST,
            "/scim/v2/Users",
            user("late@example.test"),
            None,
            413,
        )
        .await;
    drop(service);
    // A source group of a directory user changes what the identity grants.
    let before = state(&commit).await.identity;
    super::incremental_source::input(
        &root,
        json!({"epoch": 9, "members": [
            {"last": false, "users": [{"id": "u", "email": "user0@example.test", "email_verification": "verified_corporate", "active": true}]},
            {"last": true, "groups": [{"id": "group", "members": ["usr:u"]}]}]}),
    );
    super::hosts::worker_sync(&worker, &["incremental", "--kind", "members"]);
    publish(&commit);
    assert!(state(&commit).await.identity.generation > before.generation);
}

/// A user's deletion leaves a group without members as it was: the change
/// after it is made, and the group has no members.
#[tokio::test]
#[ignore = "writer HTTP and local storage; scripts/ci"]
async fn identity_directory_scim_a_user_s_deletion_leaves_a_group_without_members_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let service = Service::start(&commit, &root).await;
    let users = "/scim/v2/Users";
    let first = service
        .request(Method::POST, users, user("first@example.test"), None, 201)
        .await;
    let other = service
        .request(Method::POST, users, user("other@example.test"), None, 201)
        .await;
    let group = json!({"schemas":[GROUP],"displayName":"empty"});
    let group = service
        .request(Method::POST, "/scim/v2/Groups", group, None, 201)
        .await;
    service
        .request(
            Method::DELETE,
            &path(&other, true),
            Value::Null,
            Some(version(&other)),
            204,
        )
        .await;
    let change = patch(json!([{"op":"replace","path":"displayName","value":"First"}]));
    let changed = service
        .request(
            Method::PATCH,
            &path(&first, true),
            change,
            Some(version(&first)),
            200,
        )
        .await;
    assert_eq!(changed["displayName"], "First");
    let read = service
        .request(Method::GET, &path(&group, false), Value::Null, None, 200)
        .await;
    assert_eq!(read, group);

    // A group of exactly 1 MiB as stored before the server adds `meta`: what a
    // POST and a PATCH accept is read again, and a member of it can be revoked.
    let mut large = json!({"schemas":[GROUP],"displayName":"one","externalId":"","members":[{"value":first["id"]}]});
    let mut stored = large.clone();
    stored["id"] = group["id"].clone();
    let pad = 1024 * 1024 - serde_json::to_vec(&stored).unwrap().len();
    large["externalId"] = json!("x".repeat(pad));
    let large = service
        .request(Method::POST, "/scim/v2/Groups", large, None, 201)
        .await;
    let rename = |name: &str| patch(json!([{"op":"replace","path":"displayName","value":name}]));
    let large = service
        .request(
            Method::PATCH,
            &path(&large, false),
            rename("two"),
            Some(version(&large)),
            200,
        )
        .await;
    let before = state(&commit).await.identity;
    service
        .request(
            Method::PATCH,
            &path(&large, false),
            rename("four"),
            Some(version(&large)),
            413,
        )
        .await;
    assert_eq!(state(&commit).await.identity, before);
    let read = service
        .request(Method::GET, &path(&large, false), Value::Null, None, 200)
        .await;
    assert_eq!(read, large);
    service
        .request(
            Method::DELETE,
            &path(&changed, true),
            Value::Null,
            Some(version(&changed)),
            204,
        )
        .await;
    let read = service
        .request(Method::GET, &path(&large, false), Value::Null, None, 200)
        .await;
    assert_eq!(read["members"], json!([]));

    // Once another provider has published its directory, a change is refused, and the
    // answer and the log name the reason.
    drop(service);
    super::directory::link_account(&commit, "incremental", "u").await;
    let service = Service::start(&commit, &root).await;
    let before = state(&commit).await.identity;
    let refused = service
        .request(Method::POST, users, user("late@example.test"), None, 409)
        .await;
    assert_eq!(
        (&refused["scimType"], &refused["detail"]),
        (
            &json!("invalidValue"),
            &json!(
                "The namespace holds the directory of another provider. SCIM needs a new namespace"
            )
        )
    );
    assert_eq!(state(&commit).await.identity, before);
    drop(service);
    let logs = std::fs::read_to_string(root.join("service.stderr")).unwrap();
    let logged = "event=scim_failed status=409 code=directory_of_another_provider resource=users";
    assert!(logs.contains(logged), "{logs}");
}

/// A SCIM change whose head write storage takes, but answers only after the
/// change's 30 s deadline, is published, and the client is told so (#1116): a
/// `503` would tell the provider that nothing changed while the user it made
/// is stored.
#[tokio::test]
#[ignore = "writer HTTP and real S3; scripts/ci"]
async fn identity_directory_scim_answers_a_change_whose_head_write_outlasts_its_deadline_on_real_s3()
 {
    let (worker, commit, root) = super::incremental_source::fixture_on(Backend::S3);
    publish_initial(&worker, &commit, &root);
    // Configured once, then served through a proxy that holds the response of
    // the head write that publishes the change.
    drop(Service::start(&commit, &root).await);
    let before = state(&commit).await.identity.generation;
    let (gate, hook) = super::boundary::RequestGate::new(move |request, body, after| {
        after
            && request.starts_with("PUT ")
            && request.contains("/head.json")
            && serde_json::from_slice::<Value>(body)
                .is_ok_and(|head| head["identity"]["generation"] == before + 1)
    });
    let (endpoint, _proxy) = super::boundary::proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        hook,
    );
    let fault = super::boundary::proxied(&commit, &endpoint);
    let service = Service::start(&fault, &root).await;
    let held = std::thread::spawn(move || {
        gate.entered();
        std::thread::sleep(Duration::from_secs(35));
        gate.release();
        gate
    });
    // The answer is checked last: before it, that the change is published.
    let response = service
        .client
        .post(format!("{}/scim/v2/Users", service.endpoint))
        .bearer_auth(SCIM_TOKEN)
        .json(&user("held@example.test"))
        .send()
        .await
        .unwrap();
    let status = response.status().as_u16();
    let created: Value = response.json().await.unwrap_or(Value::Null);
    drop(held.join().unwrap());
    let generation = state(&commit).await.identity.generation;
    let listed = service
        .request(Method::GET, "/scim/v2/Users", Value::Null, None, 200)
        .await;
    let names: Vec<_> = (listed["Resources"].as_array().unwrap().iter())
        .map(|user| user["userName"].clone())
        .collect();
    assert_eq!(
        (generation, names),
        (before + 1, vec![json!("held@example.test")])
    );
    assert_eq!(status, 201, "{created}");
    assert_eq!(listed["Resources"][0]["id"], created["id"]);
}

async fn scim_sign_in(worker: &Path, commit: &Path, root: &Path) {
    use super::http_reader::{Issuer, Reader};
    let issuer = Issuer::new(root).await;
    let base = std::fs::read_to_string(commit).unwrap();
    let mail = "fixture@example.test";
    let search =
        json!({"name":"search","arguments":{"query":"fixture query","sources":["incremental"]}});
    for (profile, claim, id, header, scopes) in [
        (
            "entra",
            "oid",
            "9123cdef-1234-5678-abcd-0123456789ab",
            json!({"typ":"JWT"}),
            json!("openid fyrr:read"),
        ),
        (
            "okta",
            "uid",
            "00ujl29u0le5T6Aj10h7",
            json!({"typ":null}),
            json!(["openid", "fyrr:read"]),
        ),
    ] {
        let oidc = format!(
            r#"
[identity.oidc]
issuer = "https://issuer.one"
audience = "fyrr-http-test"
jwks_url = "{}/jwks"
profile = "{profile}"
bind_external_id = true
authorization_server = "https://login.example/oauth"
advertised_scope = "api://app/fyrr:read"
"#,
            issuer.url
        );
        std::fs::write(commit, format!("{base}{oidc}")).unwrap();
        let service = Service::start(commit, root).await;
        let mut body = user(mail);
        body["externalId"] = json!(id);
        let created = service
            .request(Method::POST, "/scim/v2/Users", body, None, 201)
            .await;
        let path = path(&created, true);
        let reader = Reader::start_appended(worker, root, |address, base| {
            format!("{oidc}\n[reader.http]\nlisten='{address}'\npublic_url='{base}/mcp'\n")
        })
        .await;
        let claims = json!({"iss":"https://issuer.one","scope":null,"scp":scopes,(claim):id});
        let token = issuer.token(mail, claims.clone(), header.clone());
        let query = async |token: &str| reader.rpc(token, 1, "tools/call", search.clone()).await;
        let hits = async || {
            let response = query(&token).await;
            assert_eq!(response.status(), 200, "{profile}");
            let answer: Value = response.json().await.unwrap();
            assert_eq!(
                answer["result"]["structuredContent"]["hits"]
                    .as_array()
                    .unwrap()
                    .len(),
                2
            );
        };
        hits().await;
        let mut renamed = user(mail);
        renamed["userName"] = json!("renamed");
        renamed["displayName"] = json!("Šárka Nová");
        let updated = service
            .request(Method::PUT, &path, renamed, None, 200)
            .await;
        assert_eq!(updated["externalId"], id);
        hits().await;
        let metadata: Value = reader
            .client
            .get(format!(
                "{}/.well-known/oauth-protected-resource",
                reader.base
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            metadata["authorization_servers"],
            json!(["https://login.example/oauth"])
        );
        assert_eq!(metadata["scopes_supported"], json!(["api://app/fyrr:read"]));
        let (wrong_scope, wrong_shape) = match profile {
            "entra" => (json!("api://app/fyrr:read"), json!(["fyrr:read"])),
            _ => (json!(["api://app/fyrr:read"]), json!("fyrr:read")),
        };
        for (field, value) in [
            ("aud", json!("other")),
            ("iss", json!("https://login.example/oauth")),
            // An ID token has no delegated scopes, even for this issuer and audience.
            ("scp", Value::Null),
            ("scp", wrong_scope),
            ("scp", wrong_shape),
            (claim, Value::Null),
            (claim, json!(mail)),
            (claim, json!("renamed")),
        ] {
            let mut bad = claims.clone();
            bad[field] = value;
            let response = query(&issuer.token(id, bad, header.clone())).await;
            assert_eq!(response.status(), 401, "{profile} {field}");
            assert!(
                response.headers()["www-authenticate"]
                    .to_str()
                    .unwrap()
                    .contains(r#"scope="api://app/fyrr:read""#)
            );
        }
        let wrong_type = issuer.token(mail, claims, json!({"typ":"at+jwt"}));
        assert_eq!(query(&wrong_type).await.status(), 401);
        let disable = patch(json!([{"op":"replace","path":"active","value":false}]));
        service
            .request(Method::PATCH, &path, disable, None, 200)
            .await;
        assert_eq!(query(&token).await.status(), 503);
        service
            .request(Method::DELETE, &path, Value::Null, None, 204)
            .await;
    }
    std::fs::write(commit, base).unwrap();
}

#[tokio::test]
#[ignore = "owned Keycloak, writer HTTP/MCP and RustFS; scripts/ci"]
async fn identity_directory_scim_crud_patch_replay_collision_and_revocation_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    // Readers use the same directory policy, with no operator/provider credentials required.
    let text = std::fs::read_to_string(&worker).unwrap();
    std::fs::write(
        &worker,
        format!("{text}\n[identity.directory]\nprovider='scim'\nissuer='https://issuer.one'\nverified_domains=['example.test']\n"),
    )
    .unwrap();
    scim_sign_in(&worker, &commit, &root).await;
    let service = Service::start(&commit, &root).await;
    let wrong = service
        .client
        .get(format!("{}/scim/v2/Users", service.endpoint))
        .bearer_auth(OP_TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(wrong.status(), 401);
    let response = service
        .client
        .get(format!("{}/admin/status", service.endpoint))
        .bearer_auth(OP_TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        response
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok()),
        Some("application/json")
    );
    let status: Value = response.json().await.unwrap();
    assert!(status["directory"].is_object());
    let schemas = service
        .request(Method::GET, "/scim/v2/Schemas", Value::Null, None, 200)
        .await;
    assert_eq!(schemas["totalResults"], 3);
    // Astra's attack: personal canonical address, a corporate alias and an
    // issuer-scoped subject must not capture the verified source's grants.
    let mut attacker = user("personal@outside.test");
    attacker["emails"]
        .as_array_mut()
        .unwrap()
        .push(json!({"value":"fixture@example.test"}));
    attacker["schemas"].as_array_mut().unwrap().push(json!(EXT));
    attacker[EXT] = json!({"subjects":[{"issuer":"https://issuer.one","subject":"attacker"}]});
    let personal = service
        .request(Method::POST, "/scim/v2/Users", attacker.clone(), None, 201)
        .await;
    assert!(
        super::directory::artifact(&commit)
            .await
            .1
            .principals
            .is_empty()
    );
    assert!(
        super::directory::artifact(&commit)
            .await
            .1
            .subjects
            .is_empty()
    );
    let before = state(&commit).await;
    let original = attacker.clone();
    attacker["userName"] = json!("another@outside.test");
    attacker[EXT]["subjects"][0]["issuer"] = json!("https://issuer.two");
    let refused = service
        .request(Method::POST, "/scim/v2/Users", attacker, None, 400)
        .await;
    assert_eq!(refused["scimType"], "invalidValue");
    assert_eq!(state(&commit).await.identity, before.identity);
    service
        .request(
            Method::DELETE,
            &path(&personal, true),
            Value::Null,
            Some(version(&personal)),
            204,
        )
        .await;
    let recreated = service
        .request(Method::POST, "/scim/v2/Users", original, None, 201)
        .await;
    assert_ne!(recreated["id"], personal["id"]);
    service
        .request(
            Method::DELETE,
            &path(&recreated, true),
            Value::Null,
            Some(version(&recreated)),
            204,
        )
        .await;
    let mut body = user("fixture@example.test");
    body["emails"][0]["display"] = json!("Team [EU]");
    body["emails"]
        .as_array_mut()
        .unwrap()
        .push(json!({"value":"second@example.test","primary":false,"type":"work"}));
    // Entra sends roles on creation, even when no role is assigned.
    body["schemas"].as_array_mut().unwrap().push(json!(
        "urn:ietf:params:scim:schemas:extension:enterprise:2.0:User"
    ));
    body["externalId"] = json!("fixture");
    body["roles"] = json!([]);
    body["meta"] = json!({"resourceType":"User"});
    body["name"] = json!({"formatted":"Test User","givenName":"Test","familyName":"User"});
    body[EXT] = json!({"subjects":[{"issuer":"https://issuer.one","subject":"same-subject"}]});
    body["schemas"].as_array_mut().unwrap().push(json!(EXT));
    // A file that does not load publishes no change of the directory.
    let text = std::fs::read_to_string(&commit).unwrap();
    std::fs::write(&commit, "[namespace").unwrap();
    service
        .request(Method::POST, "/scim/v2/Users", body.clone(), None, 503)
        .await;
    std::fs::write(&commit, text).unwrap();
    let mut u = service
        .request(Method::POST, "/scim/v2/Users", body.clone(), None, 201)
        .await;
    let before = state(&commit).await;
    assert!(u.get("roles").is_none());
    let original_version = version(&u).to_owned();
    let unordered: Value = Value::Object(
        body.as_object()
            .unwrap()
            .iter()
            .rev()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
    );
    // A semantically identical POST with different object ordering is still a replay.
    let replay = service
        .request(Method::POST, "/scim/v2/Users", unordered, None, 200)
        .await;
    assert_eq!(replay["id"], u["id"]);
    assert_eq!(state(&commit).await.identity, before.identity);
    let child=service.request(Method::POST,"/scim/v2/Groups",json!({"schemas":[GROUP],"displayName":"child","members":[{"value":u["id"],"type":"User"}]}),None,201).await;
    let mut parent=service.request(Method::POST,"/scim/v2/Groups",json!({"schemas":[GROUP],"displayName":"parent","members":[{"value":child["id"],"type":"Group"}]}),None,201).await;
    let a = super::directory::artifact(&commit).await.1;
    assert_eq!(a.subjects.len(), 1);
    assert!(a.principals.iter().any(|p| p.groups.len() == 4));
    let mut client = Mcp::open(&worker);
    assert_eq!(hit_count(&mut client), 2);
    parent=service.request(Method::PUT,&path(&parent,false),json!({"schemas":[GROUP],"displayName":"renamed-parent","members":[{"value":child["id"],"type":"Group"}]}),Some(version(&parent)),200).await;
    parent = service
        .request(
            Method::PATCH,
            &path(&parent, false),
            patch(json!([{"op":"Add","path":"members","value":[{"value":u["id"],"type":"User"}]}])),
            None,
            200,
        )
        .await;
    let group_path = path(&parent, false);
    let renamed = patch(
        json!([{"op":"replace","value":{"id":parent["id"],(format!("{GROUP}:displayName")):"Team"}}]),
    );
    // Two changes arrive while a different process holds the lease. Only
    // the first can still match the group's version when its turn comes.
    let lease = super::write_service::held_lease(&commit).await;
    let rename = || {
        service
            .client
            .patch(format!("{}{group_path}", service.endpoint))
            .bearer_auth(SCIM_TOKEN)
            .header("If-Match", version(&parent))
            .json(&renamed)
            .send()
    };
    let busy = || {
        std::fs::read_to_string(root.join("service.stderr"))
            .unwrap()
            .matches("writer_busy holder=")
            .count()
    };
    let before = busy();
    let release = async {
        wait_until_async(
            "SCIM found the lease busy",
            Duration::from_secs(10),
            Duration::from_millis(20),
            async || (busy() > before).then_some(()).ok_or(()),
        )
        .await;
        lease.release().await.unwrap();
    };
    let (a, b, ()) = tokio::join!(rename(), rename(), release);
    let mut replies = [a.unwrap(), b.unwrap()];
    replies.sort_by_key(|r| r.status());
    assert_eq!(replies.each_ref().map(|r| r.status().as_u16()), [200, 412]);
    let [accepted, stale] = replies;
    assert_eq!(
        stale.json::<Value>().await.unwrap()["scimType"],
        "invalidVers"
    );
    parent = accepted.json().await.unwrap();
    assert_eq!(parent["displayName"], "Team");
    assert_eq!(parent["members"].as_array().unwrap().len(), 2);
    let mut projected = parent.clone();
    projected.as_object_mut().unwrap().remove("members");
    let single = service
        .request(
            Method::GET,
            &format!("{group_path}?excludedAttributes=members"),
            Value::Null,
            None,
            200,
        )
        .await;
    assert_eq!(single, projected);
    service
        .request(
            Method::GET,
            &format!("{group_path}?excludedAttributes=members,externalId"),
            Value::Null,
            None,
            400,
        )
        .await;
    let list = service
        .request(
            Method::GET,
            "/scim/v2/Groups?excludedAttributes=members&filter=displayName%20eq%20%22Team%22",
            Value::Null,
            None,
            200,
        )
        .await;
    assert_eq!(list["Resources"], json!([projected]));
    let remove = patch(json!([{"op":"Remove","path":"members","value":[{"value":u["id"]}]}]));
    parent = service
        .request(Method::PATCH, &group_path, remove, None, 200)
        .await;
    assert_eq!(
        parent["members"],
        json!([{"value":child["id"],"type":"Group"}])
    );
    let before = state(&commit).await;
    let enterprise = "urn:ietf:params:scim:schemas:extension:enterprise:2.0:User";
    for (field, item) in [
        ("roles", json!([{"vlaue":"test"}])),
        ("addresses", json!([{"streetAdress":"test"}])),
        ("groups", json!([{"dipslay":"test"}])),
        (enterprise, json!({"manager":{"dsiplayName":"test"}})),
    ] {
        let mut invalid = user("new@example.test");
        invalid[field] = item.clone();
        service
            .request(Method::POST, "/scim/v2/Users", invalid.clone(), None, 400)
            .await;
        service
            .request(Method::PUT, &path(&u, true), invalid, None, 400)
            .await;
        for op in [
            json!({"op":"replace","path":field,"value":item}),
            json!({"op":"replace","value":{(field):item}}),
        ] {
            service
                .request(
                    Method::PATCH,
                    &path(&u, true),
                    patch(json!([op])),
                    None,
                    400,
                )
                .await;
        }
    }
    for fields in [
        json!({"id":"another"}),
        json!({(format!("{GROUP}:displayName")):"wrong schema"}),
        json!({"roles[primry eq true].value":"bad filter"}),
        json!({"roles[primary eq yes].value":"bad boolean"}),
        json!({r#"roles[display eq "x"][type eq "work"].value"#:"bad filter"}),
        json!({r#"roles[country eq "CZ"].value"#:"wrong field"}),
        json!({"actvie":false}),
        json!({"active":"no"}),
        json!({"name.givnName":"x"}),
        json!({"urn:ietf:params:scim:schemas:extension:enterprise:2.0:User:typo":"x"}),
    ] {
        let change = patch(json!([{"op":"replace","value":fields}]));
        service
            .request(Method::PATCH, &path(&u, true), change, None, 400)
            .await;
    }
    for invalid_path in [
        "notAnAttribute",
        r#"roles[display eq "bad\N"].value"#,
        r#"roles[display eq "bad\U0012"].value"#,
        r#"roles[type eq "work" or primary eq true].display"#,
        r#"roles[type eq "work" and typo eq "x"].display"#,
        r#"roles[display eq true].value"#,
    ] {
        let change = patch(json!([
            {"op":"replace","path":"password","value":"identity-canary"},
            {"op":"replace","path":"active","value":false},
            {"op":"replace","path":invalid_path,"value":"x"}
        ]));
        let invalid = service
            .request(
                Method::PATCH,
                &path(&u, true),
                change,
                Some(version(&u)),
                400,
            )
            .await;
        assert_eq!(invalid["scimType"], "invalidPath");
        assert!(!invalid.to_string().contains("identity-canary"));
    }
    assert_eq!(state(&commit).await.identity, before.identity);
    assert_eq!(hit_count(&mut client), 2);
    let noop = service
        .request(
            Method::PATCH,
            &path(&u, true),
            patch(json!([
                {"op":"Replace","path":format!("{USER}:nickName"),"value":"Test"},
                {"op":"Replace","path":format!("{USER}:password"),"value":"identity-canary"},
                {"op":"replace","value":{(format!("{USER}:password")):"identity-canary",(format!("{USER}:locale")):"en-US"}},
                {"op":"replace","value":{"roles":[{"type":"work","value":"User","primary":true,"display":"User"}],"addresses":[{"streetAddress":"Main","postalCode":"123"}],(enterprise):{"manager":{"displayName":"Test","value":"1","$ref":"ref"}}}},
                {"op":"Replace","path":"urn:ietf:params:scim:schemas:extension:enterprise:2.0:User:employeeNumber","value":"Eqpj"},
                {"op":"Replace","path":"phoneNumbers[type eq \"work\"].value","value":"123"},
                {"op":"Replace","path":"password","value":"identity-canary"},
                {"op":"replace","value":{"active":"TrUe","locale":"en-US","password":"identity-canary"}}
            ])),
            Some(version(&u)),
            200,
        )
        .await;
    assert_eq!(version(&noop), version(&u));
    assert_eq!(state(&commit).await.identity, before.identity);
    let before = state(&commit).await;
    service
        .request(
            Method::PATCH,
            &path(&u, true),
            patch(json!([{"op":"replace","path":"active","value":false}])),
            Some("W/\"stale\""),
            412,
        )
        .await;
    assert_eq!(state(&commit).await.identity, before.identity);
    u = service
        .request(
            Method::PATCH,
            &path(&u, true),
            patch(json!([
                {"op":"Replace","path":format!("{USER}:active"),"value":"False"},
                {"op":"Replace","path":r#"emails[type eq "work" and primary eq true].value"#,"value":"changed@example.test"},
                {"op":"Replace","path":format!(r#"{USER}:emails[display eq "Team [EU]"].value"#),"value":"fixture@example.test"},
                {"op":"Replace","path":r#"roles[type eq "work" and primary eq true].display"#,"value":"Staff"},
                {"op":"Replace","path":r#"addresses[type eq "work" and primary eq true].region"#,"value":"Québec"},
                {"op":"Replace","path":"roles[primary eq \"True\"].value","value":"User"},
                {"op":"Replace","path":"roles[primary eq true].value","value":"User"},
                {"op":"Replace","path":r#"roles[display eq "Team [EU]"].value"#,"value":"User"},
                {"op":"Replace","path":r#"roles[display eq "Team \"[EU]\""].type"#,"value":"work"},
                {"op":"Replace","path":r#"addresses[country eq "CZ"].locality"#,"value":"Brno"},
                {"op":"Replace","path":r#"addresses[region eq "Québec"].postalCode"#,"value":"G1R"},
                {"op":"Replace","path":"phoneNumbers[primary eq FALSE].value","value":"123"}
            ])),
            None,
            200,
        )
        .await;
    assert_eq!(u["active"], false);
    assert_eq!(u["emails"], body["emails"]);
    let stored = service
        .request(Method::GET, &path(&u, true), Value::Null, None, 200)
        .await;
    assert_eq!(stored, u);
    assert_eq!(
        fixture_hits(&mut client)["structuredContent"]["code"],
        "authorization_unavailable"
    );
    u = service
        .request(
            Method::PATCH,
            &path(&u, true),
            patch(json!([{"op":"replace","path":"active","value":true}])),
            Some(version(&u)),
            200,
        )
        .await;
    assert_eq!(hit_count(&mut client), 2);
    assert_ne!(
        version(&u),
        original_version,
        "restoring a resource cannot restore an old ETag"
    );
    let before_replay = state(&commit).await;
    service
        .request(
            Method::PATCH,
            &path(&u, true),
            patch(json!([{"op":"replace","path":"active","value":false}])),
            Some(&original_version),
            412,
        )
        .await;
    assert_eq!(state(&commit).await.identity, before_replay.identity);
    let names = patch(
        json!([{"op":"replace","value":{"name.givenName":"Šárka","name.familyName":"Nová","displayName":"Šárka Nová","urn:ietf:params:scim:schemas:extension:enterprise:2.0:User:employeeNumber":"Aklq"}}]),
    );
    u = service
        .request(Method::PATCH, &path(&u, true), names, None, 200)
        .await;
    assert_eq!(u["name"]["givenName"], "Šárka");
    assert_eq!(u["name"]["familyName"], "Nová");
    // Okta creates a user with a placeholder password and replaces it with PUT.
    let mut other = user("other@example.test");
    other["name"] = json!({"givenName":"Test","familyName":"User"});
    other["displayName"] = json!("Test User");
    other["externalId"] = json!("external");
    other["groups"] = json!([]);
    other["locale"] = json!("en-US");
    other["password"] = json!("identity-canary");
    other["emails"]
        .as_array_mut()
        .unwrap()
        .push(json!({"value":"fixture@example.test"}));
    let mut other = service
        .request(Method::POST, "/scim/v2/Users", other, None, 201)
        .await;
    assert_eq!(hit_count(&mut client), 0);
    other = service
        .request(
            Method::PATCH,
            &path(&other, true),
            patch(json!([{"op":"remove","path":"emails[value eq \"fixture@example.test\"]"}])),
            Some(version(&other)),
            200,
        )
        .await;
    assert_eq!(hit_count(&mut client), 2);
    assert!(!other.to_string().contains("identity-canary"));
    let mut replacement = user("other@example.test");
    replacement["userName"] = json!("renamed");
    replacement["active"] = json!("TRUE");
    replacement["locale"] = json!("en-US");
    replacement["password"] = json!("identity-canary");
    replacement["urn:ietf:params:scim:schemas:extension:enterprise:2.0:User"] =
        json!({"department":"Sales"});
    replacement["emails"]
        .as_array_mut()
        .unwrap()
        .push(json!({"value":"home@example.test","type":"home"}));
    other = service
        .request(Method::PUT, &path(&other, true), replacement, None, 200)
        .await;
    assert_eq!(other["userName"], "renamed");
    assert!(other.get("externalId").is_none());
    assert_eq!(other["active"], true);
    assert!(other.get("locale").is_none());
    assert!(!other.to_string().contains("identity-canary"));
    for (field, mail, expected) in [
        ("emails.value", "HOME", 1),
        ("emails[type eq \"work\"].value", "other", 1),
        ("emails[type eq \"work\"].value", "home", 0),
    ] {
        let filter = format!(r#"{field} eq "{mail}@example.test""#);
        let query =
            reqwest::Url::parse_with_params("http://localhost", [("filter", filter)]).unwrap();
        let list = service
            .request(
                Method::GET,
                &format!("/scim/v2/Users?{}", query.query().unwrap()),
                Value::Null,
                None,
                200,
            )
            .await;
        assert_eq!(list["totalResults"], expected);
        if expected == 1 {
            assert_eq!(list["Resources"][0], other);
        }
    }
    // Reconciliation reads (GET/list only) change no resource and write no
    // new identity generation.
    let identity = state(&commit).await.identity;
    service
        .request(
            Method::GET,
            "/scim/v2/Users?count=1001",
            Value::Null,
            None,
            400,
        )
        .await;
    service
        .request(Method::GET, "/scim/v2/Users", Value::Null, None, 200)
        .await;
    assert_eq!(state(&commit).await.identity, identity);
    assert_eq!(hit_count(&mut client), 2);
    let listed = service
        .request(
            Method::GET,
            "/scim/v2/Users?startIndex=1&count=1",
            Value::Null,
            None,
            200,
        )
        .await;
    assert_eq!(listed["totalResults"], 2);
    assert_eq!(listed["itemsPerPage"], 1);
    // A read formats only what it returns; each response is whole: a point
    // read, a filtered page, an empty page and a missing ID.
    let all = service
        .request(Method::GET, "/scim/v2/Users", Value::Null, None, 200)
        .await;
    let resources = all["Resources"].as_array().unwrap();
    // Lists are in ID order: the full list and its first page, whatever order
    // the resources were created in.
    let mut ids = [u["id"].as_str().unwrap(), other["id"].as_str().unwrap()];
    ids.sort_unstable();
    let listed_ids: Vec<_> = resources
        .iter()
        .map(|r| r["id"].as_str().unwrap())
        .collect();
    assert_eq!(listed_ids, ids);
    assert_eq!(listed["Resources"][0]["id"], ids[0]);
    // The page holds the whole first resource, `meta` and all.
    assert_eq!(listed["Resources"], json!([resources[0]]));
    let listed_other = resources.iter().find(|r| r["id"] == other["id"]).unwrap();
    assert_eq!(*listed_other, other);
    // A point read carries the version of the last write as its ETag header.
    let point = service
        .client
        .get(format!("{}{}", service.endpoint, path(&other, true)))
        .bearer_auth(SCIM_TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(point.status().as_u16(), 200);
    assert_eq!(
        point.headers().get("ETag").and_then(|v| v.to_str().ok()),
        Some(version(&other))
    );
    assert_eq!(point.json::<Value>().await.unwrap(), other);
    let filtered = service
        .request(
            Method::GET,
            "/scim/v2/Users?filter=userName%20eq%20%22RENAMED%22",
            Value::Null,
            None,
            200,
        )
        .await;
    let list = "urn:ietf:params:scim:api:messages:2.0:ListResponse";
    assert_eq!(
        filtered,
        json!({"schemas":[list],"totalResults":1,"startIndex":1,"itemsPerPage":1,"Resources":[other]})
    );
    let empty = service
        .request(
            Method::GET,
            "/scim/v2/Users?count=0",
            Value::Null,
            None,
            200,
        )
        .await;
    assert_eq!(
        empty,
        json!({"schemas":[list],"totalResults":2,"startIndex":1,"itemsPerPage":0,"Resources":[]})
    );
    let missing = service
        .request(
            Method::GET,
            "/scim/v2/Users/no-such-user",
            Value::Null,
            None,
            404,
        )
        .await;
    assert_eq!(
        missing,
        json!({"schemas":["urn:ietf:params:scim:api:messages:2.0:Error"],"status":"404","detail":"Request could not be applied"})
    );
    let too_large = service
        .client
        .post(format!("{}/scim/v2/Users", service.endpoint))
        .bearer_auth(SCIM_TOKEN)
        .header("Content-Type", "application/scim+json")
        .body(" ".repeat(1024 * 1024 + 1))
        .send()
        .await
        .unwrap();
    assert_eq!(too_large.status(), 413);
    service
        .request(Method::DELETE, &path(&u, true), Value::Null, None, 204)
        .await;
    publish(&commit);
    assert_eq!(
        fixture_hits(&mut client)["structuredContent"]["code"],
        "authorization_unavailable"
    );
    let after = state(&commit).await;
    service
        .request(
            Method::DELETE,
            &path(&u, true),
            Value::Null,
            Some(version(&u)),
            404,
        )
        .await;
    assert_eq!(state(&commit).await.identity, after.identity);
    service
        .request(
            Method::DELETE,
            &path(&other, true),
            Value::Null,
            Some(version(&other)),
            204,
        )
        .await;
    // Deleting a member changes group ETags, so obtain the current versions first.
    parent = service
        .request(Method::GET, &path(&parent, false), Value::Null, None, 200)
        .await;
    service
        .request(
            Method::DELETE,
            &path(&parent, false),
            Value::Null,
            Some(version(&parent)),
            204,
        )
        .await;
    let child = service
        .request(Method::GET, &path(&child, false), Value::Null, None, 200)
        .await;
    service
        .request(
            Method::DELETE,
            &path(&child, false),
            Value::Null,
            Some(version(&child)),
            204,
        )
        .await;
    // A state that comes back, here the empty one, is an object of its own.
    let empty = scim_state(&commit).await;
    let again = service
        .request(
            Method::POST,
            "/scim/v2/Users",
            user("again@example.test"),
            None,
            201,
        )
        .await;
    service
        .request(
            Method::DELETE,
            &path(&again, true),
            Value::Null,
            Some(version(&again)),
            204,
        )
        .await;
    let later = scim_state(&commit).await;
    assert_eq!(later.digest, empty.digest);
    assert_ne!(later.object, empty.object);
    let epoch = state(&commit).await.lease.unwrap().epoch;
    assert!(
        later
            .object
            .starts_with(&format!("directory/state-{epoch}-")),
        "{epoch}: {}",
        later.object
    );
    // Maintenance keeps the snapshot and the state it names. A delete of what came
    // before that lands after its lease hits no state that has come back.
    let directory = async || {
        use futures::TryStreamExt;
        let loaded = fyrr_core::config::load(&commit).unwrap();
        let (store, root) = fyrr_storage::namespace_store(&loaded.config).unwrap();
        let listed: Vec<_> = store
            .list(Some(&root.clone().join("directory")))
            .try_collect()
            .await
            .unwrap();
        listed
            .iter()
            .map(|o| fyrr_storage::relative_path(&o.location, &root))
            .collect::<std::collections::BTreeSet<_>>()
    };
    let stored = directory().await;
    assert!(stored.len() > 20, "{stored:?}");
    super::hosts::command(&commit, &["writer", "maintain"]);
    assert_eq!(directory().await, stored);
    fyrr_core::clock::advance(Duration::from_secs(25 * 3600)).unwrap();
    let (gate, hook) = super::boundary::RequestGate::new(|request, _, after| {
        !after && request.starts_with("DELETE ") && request.contains("/directory/state-")
    });
    let (endpoint, proxy) = super::boundary::proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        hook,
    );
    let late = super::boundary::proxied(&commit, &endpoint);
    let late = std::thread::spawn(move || {
        host_command(&late)
            .args(["writer", "maintain"])
            .output()
            .unwrap()
    });
    gate.entered();
    // Maintenance holds the lease: a change answers at once, and says when to
    // try again.
    let third = user("third@example.test");
    let refused = service
        .client
        .post(format!("{}/scim/v2/Users", service.endpoint))
        .bearer_auth(SCIM_TOKEN)
        .json(&third)
        .send()
        .await
        .unwrap();
    assert_eq!(
        (
            refused.status().as_u16(),
            refused.headers()["retry-after"].to_str().unwrap()
        ),
        (503, "1")
    );
    fyrr_core::clock::advance(Duration::from_secs(120)).unwrap();
    let third = service
        .request(Method::POST, "/scim/v2/Users", third, None, 201)
        .await;
    service
        .request(
            Method::DELETE,
            &path(&third, true),
            Value::Null,
            Some(version(&third)),
            204,
        )
        .await;
    let back = scim_state(&commit).await;
    assert_eq!(back.digest, empty.digest);
    gate.release();
    assert!(!late.join().unwrap().status.success());
    drop(gate);
    drop(proxy);
    assert!(directory().await.contains(&back.object));
    fyrr_core::clock::advance(Duration::from_secs(25 * 3600)).unwrap();
    super::hosts::command(&commit, &["writer", "maintain"]);
    let stored = directory().await;
    assert!(
        stored.len() == 2 && stored.contains(&back.object),
        "{stored:?}"
    );
    service
        .request(Method::GET, "/scim/v2/Users", Value::Null, None, 200)
        .await;
    service
        .request(
            Method::POST,
            "/scim/v2/Users",
            user("fourth@example.test"),
            None,
            201,
        )
        .await;
    drop(client);
    drop(service);
    let logs = std::fs::read_to_string(root.join("service.stderr")).unwrap();
    for marker in [
        SCIM_TOKEN,
        OP_TOKEN,
        "fixture@example.test",
        "same-subject",
        "issuer.one",
        "identity-canary",
    ] {
        assert!(!logs.contains(marker));
    }
}

async fn keycloak_token(client: &Client, endpoint: &str, username: &str, password: &str) -> String {
    use base64::Engine;
    let response = client
        .post(format!(
            "{endpoint}/realms/master/protocol/openid-connect/token"
        ))
        .form(&[
            ("client_id", "admin-cli"),
            ("grant_type", "password"),
            ("username", username),
            ("password", password),
        ])
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let body: Value = response.json().await.unwrap();
    let token = body["access_token"].as_str().unwrap();
    let claims: Value = serde_json::from_slice(
        &base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(token.split('.').nth(1).unwrap())
            .unwrap(),
    )
    .unwrap();
    assert_eq!(claims["iss"], format!("{endpoint}/realms/master"));
    token.to_owned()
}

fn directory_command(config: &Path, token: Option<&str>) -> Output {
    let mut command = host_command(config);
    command.args(["writer", "sync", "--directory"]);
    if let Some(token) = token {
        command.env("KEYCLOAK_TOKEN", token);
    }
    command.output().unwrap()
}
#[tokio::test]
#[ignore = "owned Keycloak admin API, CLI/MCP and local storage; scripts/ci"]
async fn identity_directory_keycloak_pull_nested_deactivation_on_storage() {
    let endpoint = std::env::var("FYRR_TEST_KEYCLOAK_ENDPOINT").unwrap();
    let username = std::env::var("FYRR_TEST_KEYCLOAK_USERNAME").unwrap();
    let password = std::env::var("FYRR_TEST_KEYCLOAK_PASSWORD").unwrap();
    let client = Client::new();
    // Dense setup and the large import can outlive an admin access token.
    // Authenticate each operation with Keycloak; keep real token lifetimes.
    let fresh_token = async || keycloak_token(&client, &endpoint, &username, &password).await;
    let realm = format!(
        "fyrr-directory-{}-{}",
        std::process::id(),
        fyrr_core::clock::now().timestamp_micros()
    );
    let base = format!("{endpoint}/admin/realms/{realm}");
    assert_eq!(
        client
            .post(format!("{endpoint}/admin/realms"))
            .bearer_auth(fresh_token().await)
            .json(&json!({"realm":realm,"enabled":true,"sslRequired":"none","organizationsEnabled":true,"duplicateEmailsAllowed":true,"loginWithEmailAllowed":false}))
            .send()
            .await
            .unwrap()
            .status(),
        201
    );
    for (email, verified) in [
        ("fixture@example.test", true),
        ("unverified@example.test", false),
        ("personal@example.org", true),
    ] {
        assert_eq!(
            client
                .post(format!("{base}/users"))
                .bearer_auth(fresh_token().await)
                .json(
                    &json!({"username":email,"email":email,"emailVerified":verified,"enabled":true})
                )
                .send()
                .await
                .unwrap()
                .status(),
            201
        );
    }
    let users: Value = client
        .get(format!("{base}/users"))
        .bearer_auth(fresh_token().await)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let uid = users
        .as_array()
        .unwrap()
        .iter()
        .find(|u| u["email"] == "fixture@example.test")
        .unwrap()["id"]
        .as_str()
        .unwrap();
    let response = client
        .post(format!("{base}/groups"))
        .bearer_auth(fresh_token().await)
        .json(&json!({"name":"parent"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 201);
    let parent = response.headers()["location"]
        .to_str()
        .unwrap()
        .rsplit('/')
        .next()
        .unwrap()
        .to_owned();
    let response = client
        .post(format!("{base}/groups/{parent}/children"))
        .bearer_auth(fresh_token().await)
        .json(&json!({"name":"child"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 201);
    let child = response.headers()["location"]
        .to_str()
        .unwrap()
        .rsplit('/')
        .next()
        .unwrap()
        .to_owned();
    assert_eq!(
        client
            .put(format!("{base}/users/{uid}/groups/{child}"))
            .bearer_auth(fresh_token().await)
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let directory = format!(
        "\n[identity.directory]\nprovider='keycloak'\nendpoint='{endpoint}'\nrealm='{realm}'\nverified_domains=['example.test']\ncredentials={{env='KEYCLOAK_TOKEN'}}\nsync_interval='15m'\n"
    );
    for config in [&worker, &commit] {
        std::fs::write(
            config,
            format!("{}{directory}", std::fs::read_to_string(config).unwrap()),
        )
        .unwrap();
    }
    let output = directory_command(&commit, Some(&fresh_token().await));
    assert!(output.status.success(), "{}", report(&output));
    let a = super::directory::artifact(&commit).await.1;
    assert_eq!(a.principals.len(), 1);
    assert_eq!(a.subjects.len(), 1);
    assert!(a.principals.iter().any(|p| p.groups.len() == 4));
    let mut mcp = Mcp::open(&worker);
    assert_eq!(hit_count(&mut mcp), 2);
    // An unchanged successful pull publishes nothing.
    let before = state(&commit).await;
    let result = directory_command(&commit, Some(&fresh_token().await));
    assert!(result.status.success(), "{}", report(&result));
    assert_eq!(state(&commit).await.identity, before.identity);
    assert_eq!(hit_count(&mut mcp), 2);
    // A valid HTTP short page is not completion: retain real Keycloak counts,
    // but truncate a directory page. No publication may result. Memberships
    // are truncated once: a second read that finds the same list lets it stand.
    for truncated in ["users", "groups", "memberships"] {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };
        let select = truncated.to_owned();
        let observed = Arc::new(AtomicBool::new(false));
        let captured = observed.clone();
        let transform: super::boundary::ResponseTransform = Arc::new(move |request, response| {
            let route = request.split_whitespace().nth(1).unwrap_or_default();
            let path = route.split('?').next().unwrap_or_default();
            let truncate = match select.as_str() {
                "users" => path.ends_with("/users"),
                "groups" => path.ends_with("/groups") && !path.contains("/users/"),
                _ => path.ends_with("/groups") && path.contains("/users/"),
            };
            if request.starts_with("GET ") && truncate && response.starts_with(b"HTTP/1.1 200") {
                super::boundary::rewrite_ok_body(response, |body| {
                    if select == "memberships"
                        && (body.as_slice() == b"[]" || captured.load(Ordering::SeqCst))
                    {
                        return false;
                    }
                    captured.store(true, Ordering::SeqCst);
                    *body = b"[]".to_vec();
                    true
                });
            }
        });
        let stop = Arc::new(AtomicBool::new(false));
        let (proxy, thread) =
            super::boundary::proxy_transform(endpoint.to_owned(), stop.clone(), transform, None);
        let mut _guard = thread;
        _guard.resume = Arc::new(AtomicBool::new(true));
        let truncated_config = root.join(format!("truncated-{truncated}.toml"));
        let real_issuer = format!("{endpoint}/realms/{realm}");
        let config_text = std::fs::read_to_string(&commit)
            .unwrap()
            .replace_exactly(
                &format!("endpoint='{endpoint}'"),
                &format!("endpoint='{proxy}'"),
                1,
            )
            .replace_exactly(
                "provider='keycloak'",
                &format!("provider='keycloak'\nissuer='{real_issuer}'"),
                1,
            );
        std::fs::write(&truncated_config, config_text).unwrap();
        let before = state(&commit).await;
        // Keycloak derives its issuer from the request origin. Authenticate
        // through the same proxy as the directory read, keeping the configured
        // subject issuer at the real endpoint above.
        let proxy_token = keycloak_token(&client, &proxy, &username, &password).await;
        assert!(
            !directory_command(&truncated_config, Some(&proxy_token))
                .status
                .success()
        );
        assert!(
            observed.load(Ordering::SeqCst),
            "the authenticated {truncated} response was actually truncated"
        );
        assert_eq!(state(&commit).await.identity, before.identity);
    }
    let before = state(&commit).await;
    assert!(
        !directory_command(&commit, Some("invalid-bearer-canary"))
            .status
            .success()
    );
    assert_eq!(state(&commit).await.identity, before.identity);
    // Keycloak counts an organization group among a user's groups and does not
    // list it, and two accounts have one address. A removed membership lands all
    // the same, and so does the disabled user after it.
    let create = async |path: &str, body: Value| {
        let response = client
            .post(format!("{base}/{path}"))
            .bearer_auth(fresh_token().await)
            .json(&body)
            .send()
            .await
            .unwrap();
        assert!(response.status().is_success(), "{path}");
        let location = response.headers().get("location");
        location.map(|url| url.to_str().unwrap().rsplit('/').next().unwrap().to_owned())
    };
    for name in ["twin-a", "twin-b"] {
        let twin = json!({"username":name,"email":"twin@example.test","emailVerified":true,"enabled":true});
        create("users", twin).await;
    }
    let organization = json!({"name":"org","domains":[{"name":"example.test"}]});
    let organization = create("organizations", organization).await.unwrap();
    let organization = format!("organizations/{organization}");
    create(&format!("{organization}/members"), json!(uid)).await;
    let groups = format!("{organization}/groups");
    let group = create(&groups, json!({"name":"team"})).await.unwrap();
    for (method, path) in [
        (
            Method::PUT,
            format!("{organization}/groups/{group}/members/{uid}"),
        ),
        (Method::DELETE, format!("users/{uid}/groups/{child}")),
    ] {
        let response = client
            .request(method, format!("{base}/{path}"))
            .bearer_auth(fresh_token().await)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 204, "{path}");
    }
    let counted: Value = client
        .get(format!("{base}/users/{uid}/groups/count"))
        .bearer_auth(fresh_token().await)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(counted["count"], 1);
    let output = directory_command(&commit, Some(&fresh_token().await));
    assert!(output.status.success(), "{}", report(&output));
    let a = super::directory::artifact(&commit).await.1;
    assert_eq!(a.principals.len(), 1);
    // The two groups of the source stay, `child` and `parent` of Keycloak go.
    assert_eq!(a.principals[0].groups.len(), 2);
    assert_eq!(
        client
            .put(format!("{base}/users/{uid}"))
            .bearer_auth(fresh_token().await)
            .json(&json!({"enabled":false}))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    assert!(
        directory_command(&commit, Some(&fresh_token().await))
            .status
            .success()
    );
    publish(&commit);
    assert_eq!(
        fixture_hits(&mut mcp)["structuredContent"]["code"],
        "authorization_unavailable"
    );
    drop(mcp);
    // A valid realm may require more than ten thousand membership requests.
    let users: Vec<_> = (0..3400)
        .map(|index| {
            let email = format!("bulk-{index}@example.test");
            json!({"username":email,"email":email,"emailVerified":true,"enabled":true})
        })
        .collect();
    assert_eq!(
        client
            .post(format!("{base}/partialImport"))
            .bearer_auth(fresh_token().await)
            .json(&json!({"ifResourceExists":"FAIL","users":users}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let before = state(&commit).await.identity;
    let output = directory_command(&commit, Some(&fresh_token().await));
    assert!(output.status.success(), "{}", report(&output));
    assert_eq!(
        super::directory::artifact(&commit).await.1.principals.len(),
        3400
    );
    assert_ne!(state(&commit).await.identity, before);
    assert_eq!(
        client
            .delete(base)
            .bearer_auth(fresh_token().await)
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
}

/// The kind of a stored object, from its path below the namespace root: a run's
/// own names (epochs, digests, generations) left out.
fn object_kind(object: &str) -> String {
    match object.split_once('/') {
        Some(("directory", name)) if name.starts_with("state-") => "directory state".into(),
        Some(("directory", _)) => "directory snapshot".into(),
        Some((kind, _)) => kind.into(),
        None => object.into(),
    }
}

impl Service {
    /// The end of the storage log so far.
    fn mark(&self) -> u64 {
        std::fs::metadata(&self.log).map_or(0, |m| m.len())
    }
    /// The end of the storage log once the service and the source workers it
    /// woke have made no request for two windows in a row.
    async fn quiet(&self) -> u64 {
        let (mut quiet, mut mark) = (0, None);
        wait_until_async(
            "storage requests settle",
            Duration::from_secs(120),
            Duration::from_secs(2),
            async || {
                let now = self.mark();
                quiet = if mark == Some(now) { quiet + 1 } else { 0 };
                mark = Some(now);
                if quiet == 2 { Ok(now) } else { Err(now) }
            },
        )
        .await
    }
    /// The storage requests of the service between `from` and `to`, as
    /// `METHOD kind`, in order. An object no longer stored, or never stored, is
    /// `{absent}`.
    async fn requests_between(&self, config: &Path, from: u64, to: u64) -> Vec<String> {
        use futures::TryStreamExt;
        let loaded = fyrr_core::config::load(config).unwrap();
        let (store, root) = fyrr_storage::namespace_store(&loaded.config).unwrap();
        let listed: Vec<_> = store.list(Some(&root)).try_collect().await.unwrap();
        let mut kinds = std::collections::BTreeMap::new();
        for meta in listed {
            let key = fyrr_core::limits::digest(meta.location.as_ref().as_bytes())
                .trim_start_matches("sha256:")
                .to_owned();
            let object = fyrr_storage::relative_path(&meta.location, &root);
            kinds.insert(key, object_kind(&object));
        }
        let key = fyrr_core::limits::digest(root.clone().join("head.json").as_ref().as_bytes())
            .trim_start_matches("sha256:")
            .to_owned();
        kinds.insert(key, "head.json".into());
        let bytes = std::fs::read(&self.log).unwrap();
        String::from_utf8(
            bytes[usize::try_from(from).unwrap()..usize::try_from(to).unwrap()].to_vec(),
        )
        .unwrap()
        .lines()
        .map(|line| {
            let record: Value = serde_json::from_str(line).unwrap();
            let kind = kinds
                .get(record["key_sha256"].as_str().unwrap())
                .map_or("{absent}", String::as_str);
            format!("{} {kind}", record["method"].as_str().unwrap())
        })
        .collect()
    }
}

/// The storage requests of a SCIM change that is published: the snapshot, the
/// state, the identity and the source's members read once each, and the
/// snapshot, the state and the identity written.
const PUBLISHED: &[(&str, usize)] = &[
    ("GET directory snapshot", 1),
    ("GET directory state", 1),
    ("GET head.json", 2),
    ("GET identity", 1),
    ("GET members", 1),
    ("PUT directory snapshot", 1),
    ("PUT directory state", 1),
    ("PUT head.json", 3),
    ("PUT identity", 1),
];

/// The storage requests of SCIM calls by method and kind of object, measured
/// on main: a `PATCH` that adds a member to a group, a changed `PATCH` of a user,
/// the same `PATCH` again, which changes nothing, and a point read of the user.
/// Each stored identity input is read at most once a call.
const SCIM_REQUESTS: [(&str, &[(&str, usize)]); 4] = [
    ("PATCH Groups/{id} members", PUBLISHED),
    ("PATCH Users/{id}, changed", PUBLISHED),
    (
        "PATCH Users/{id}, unchanged",
        &[
            ("GET directory snapshot", 1),
            ("GET directory state", 1),
            ("GET head.json", 2),
            ("GET identity", 1),
            ("PUT head.json", 2),
        ],
    ),
    (
        "GET Users/{id}",
        &[
            ("GET directory snapshot", 1),
            ("GET directory state", 1),
            ("GET head.json", 1),
        ],
    ),
];

/// The storage requests of SCIM calls on `backend` (`SCIM_REQUESTS`). Each is
/// counted from a quiet log to its answer: a published change wakes the source
/// workers, whose requests the same log records. A failed call logs its closed
/// code and the kind of resource, nothing that names a user; a refused token
/// logs nothing.
async fn scim_requests_on(backend: Option<Backend>) {
    let (worker, commit, root) = match backend {
        Some(backend) => super::incremental_source::fixture_on(backend),
        None => fixture(),
    };
    publish_initial(&worker, &commit, &root);
    std::fs::write(&commit, super::boundary::unrenewed(&commit)).unwrap();
    let service = Service::start(&commit, &root).await;
    let first = service
        .request(
            Method::POST,
            "/scim/v2/Users",
            user("first@example.test"),
            None,
            201,
        )
        .await;
    let second = service
        .request(
            Method::POST,
            "/scim/v2/Users",
            user("second@example.test"),
            None,
            201,
        )
        .await;
    let group = json!({"schemas":[GROUP],"displayName":"team","members":[{"value":first["id"],"type":"User"}]});
    let group = service
        .request(Method::POST, "/scim/v2/Groups", group, None, 201)
        .await;
    let mut calls = Vec::new();
    let member =
        json!([{"op":"add","path":"members","value":[{"value":second["id"],"type":"User"}]}]);
    let mark = service.quiet().await;
    service
        .request(
            Method::PATCH,
            &path(&group, false),
            patch(member),
            Some(version(&group)),
            200,
        )
        .await;
    calls.push(
        service
            .requests_between(&commit, mark, service.mark())
            .await,
    );
    let change = patch(json!([{"op":"replace","path":"displayName","value":"First"}]));
    let mark = service.quiet().await;
    let changed = service
        .request(
            Method::PATCH,
            &path(&first, true),
            change.clone(),
            Some(version(&first)),
            200,
        )
        .await;
    calls.push(
        service
            .requests_between(&commit, mark, service.mark())
            .await,
    );
    let mark = service.quiet().await;
    service
        .request(
            Method::PATCH,
            &path(&first, true),
            change,
            Some(version(&changed)),
            200,
        )
        .await;
    calls.push(
        service
            .requests_between(&commit, mark, service.mark())
            .await,
    );
    let mark = service.quiet().await;
    let read = service
        .request(Method::GET, &path(&first, true), Value::Null, None, 200)
        .await;
    assert_eq!(read["displayName"], "First");
    calls.push(
        service
            .requests_between(&commit, mark, service.mark())
            .await,
    );
    for ((call, measured), requests) in SCIM_REQUESTS.iter().zip(&calls) {
        super::boundary::as_measured(&format!("SCIM {call}"), requests, measured);
    }
    // A stale version, and an unknown resource.
    service
        .request(
            Method::PATCH,
            &path(&first, true),
            patch(json!([{"op":"replace","path":"displayName","value":"Stale"}])),
            Some(version(&first)),
            412,
        )
        .await;
    service
        .request(
            Method::GET,
            "/scim/v2/Groups/unknown",
            Value::Null,
            None,
            404,
        )
        .await;
    // A refused token logs nothing, on an operator route or a SCIM one: a
    // caller without a token cannot fill the log.
    for (path, token) in [("/admin/status", SCIM_TOKEN), ("/scim/v2/Users", OP_TOKEN)] {
        let refused = service
            .client
            .get(format!("{}{path}", service.endpoint))
            .bearer_auth(token)
            .send()
            .await
            .unwrap();
        assert_eq!(refused.status(), 401, "{path}");
    }
    drop(service);
    let logs = std::fs::read_to_string(root.join("service.stderr")).unwrap();
    let failed: Vec<&str> = logs
        .lines()
        .filter(|line| line.contains("event=scim_failed"))
        .collect();
    assert_eq!(
        failed,
        [
            "writer_service event=scim_failed status=412 code=invalidVers resource=users",
            "writer_service event=scim_failed status=404 code=notFound resource=groups",
        ],
        "{logs}"
    );
    for marker in [SCIM_TOKEN, "first@example.test", "second@example.test"] {
        assert!(!logs.contains(marker));
    }
}

#[tokio::test]
#[ignore = "writer HTTP and local storage; scripts/ci"]
async fn identity_directory_scim_reads_each_stored_object_once_per_call_on_storage() {
    scim_requests_on(None).await;
}

#[tokio::test]
#[ignore = "writer HTTP and real S3; scripts/ci"]
async fn identity_directory_scim_reads_each_stored_object_once_per_call_on_real_s3() {
    scim_requests_on(Some(Backend::S3)).await;
}
