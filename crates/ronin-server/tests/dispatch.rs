//! Dispatching parameterized jobs: the child job (public Jobs API docs,
//! "Dispatch Job"; jobspec `parameterized` block docs; jobs HTTP API plan
//! Q45, Task 37).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::BTreeMap;

use indexmap::IndexMap;
use ronin_server::dispatch::{DispatchError, DispatchRequest, MAX_PAYLOAD, dispatched_child};
use ronin_structs::go::Bytes;
use ronin_structs::{Job, ParameterizedJobConfig};

const NOW: i64 = 1_767_225_600;

fn parent(payload: &str, required: &[&str], optional: &[&str]) -> Job {
    Job {
        id: "example".into(),
        name: "example".into(),
        namespace: "default".into(),
        r#type: "batch".into(),
        meta: Some(IndexMap::from([
            ("team".to_owned(), "a".to_owned()),
            ("tier".to_owned(), "1".to_owned()),
        ])),
        parameterized_job: Some(Box::new(ParameterizedJobConfig {
            payload: payload.into(),
            meta_required: Some(required.iter().map(|s| (*s).to_owned()).collect()),
            meta_optional: Some(optional.iter().map(|s| (*s).to_owned()).collect()),
        })),
        version: 3,
        create_index: 5,
        modify_index: 7,
        job_modify_index: 7,
        stable: true,
        version_tag: Some(Box::new(ronin_structs::JobVersionTag {
            name: "golden".into(),
            ..Default::default()
        })),
        submit_time: 42,
        ..Default::default()
    }
}

fn request(payload: &[u8], meta: &[(&str, &str)]) -> DispatchRequest {
    DispatchRequest {
        payload: payload.to_vec(),
        meta: meta
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect::<BTreeMap<_, _>>(),
        ..DispatchRequest::default()
    }
}

// req: API-001 (the child's ID follows the docs sample; it is the
// parent's spec, dispatched, with the parameterized block, Q120)
#[test]
fn the_child_follows_the_docs_id() {
    let p = parent("", &[], &[]);
    let child = dispatched_child(&p, &request(b"", &[]), NOW, "81644024").unwrap();
    assert_eq!(child.id, "example/dispatch-1767225600-81644024");
    assert_eq!(child.name, child.id);
    assert_eq!(child.parent_id, "example");
    assert!(child.dispatched);
    assert_eq!(child.parameterized_job, p.parameterized_job);
    assert_eq!(
        (
            child.version,
            child.create_index,
            child.modify_index,
            child.job_modify_index
        ),
        (0, 0, 0, 0)
    );
    assert_eq!((child.stable, child.submit_time), (false, 0));
    assert!(
        child.version_tag.is_none(),
        "tags belong to the parent's version"
    );
    assert_eq!(child.r#type, "batch");
    assert_eq!(child.payload, None, "no payload, none stored");
}

// req: API-001 (IdPrefixTemplate goes into the ID, Q45; the token is kept)
#[test]
fn a_prefix_template_goes_into_the_id() {
    let req = DispatchRequest {
        id_prefix_template: "nightly".into(),
        idempotency_token: "tok".into(),
        ..request(b"", &[])
    };
    let child = dispatched_child(&parent("", &[], &[]), &req, NOW, "0000000a").unwrap();
    assert_eq!(child.id, "example/dispatch-nightly-1767225600-0000000a");
    assert_eq!(child.dispatch_idempotency_token, "tok");
}

// req: API-001 (the dispatch meta overlays the parent's)
#[test]
fn meta_is_overlaid() {
    let child = dispatched_child(
        &parent("", &["tier"], &["extra"]),
        &request(b"", &[("tier", "2"), ("extra", "x")]),
        NOW,
        "1",
    )
    .unwrap();
    assert_eq!(
        child.meta.unwrap(),
        IndexMap::from([
            ("team".to_owned(), "a".to_owned()),
            ("tier".to_owned(), "2".to_owned()),
            ("extra".to_owned(), "x".to_owned()),
        ])
    );
}

// req: API-003 (payload rules: forbidden, required, optional, and the
// 16 KiB limit on decoded bytes)
#[test]
fn payload_rules() {
    let check = |mode: &str, payload: &[u8]| {
        dispatched_child(&parent(mode, &[], &[]), &request(payload, &[]), NOW, "1")
            .map(|c| c.payload)
    };
    assert_eq!(
        check("forbidden", b"x"),
        Err(DispatchError::PayloadForbidden)
    );
    assert_eq!(check("forbidden", b""), Ok(None));
    assert_eq!(check("required", b""), Err(DispatchError::PayloadRequired));
    assert_eq!(check("required", b"x"), Ok(Some(Bytes(b"x".to_vec()))));
    assert_eq!(check("optional", b"x"), Ok(Some(Bytes(b"x".to_vec()))));
    assert_eq!(check("", b""), Ok(None));
    assert!(check("", &vec![0; MAX_PAYLOAD]).is_ok());
    assert_eq!(
        check("", &vec![0; MAX_PAYLOAD + 1]),
        Err(DispatchError::PayloadSize)
    );
    assert_eq!(MAX_PAYLOAD, 16384);
    assert_eq!(
        DispatchError::PayloadForbidden.to_string(),
        "payload is not allowed"
    );
    assert_eq!(
        DispatchError::PayloadRequired.to_string(),
        "payload is required"
    );
    assert_eq!(
        DispatchError::PayloadSize.to_string(),
        "payload exceeds maximum size of 16384 bytes"
    );
}

// req: API-003 (meta rules: required keys present, no unexpected keys;
// the texts list the keys sorted)
#[test]
fn meta_rules() {
    let p = parent("", &["b", "a"], &["opt"]);
    assert_eq!(
        dispatched_child(&p, &request(b"", &[("opt", "1")]), NOW, "1"),
        Err(DispatchError::MetaMissing(vec!["a".into(), "b".into()]))
    );
    assert_eq!(
        dispatched_child(
            &p,
            &request(b"", &[("a", "1"), ("b", "2"), ("z", "3"), ("y", "4")]),
            NOW,
            "1"
        )
        .unwrap_err(),
        DispatchError::MetaUnexpected(vec!["y".into(), "z".into()])
    );
    assert!(dispatched_child(&p, &request(b"", &[("a", "1"), ("b", "2")]), NOW, "1").is_ok());
    assert_eq!(
        DispatchError::MetaMissing(vec!["a".into(), "b".into()]).to_string(),
        "missing required meta keys: a, b"
    );
    assert_eq!(
        DispatchError::MetaUnexpected(vec!["y".into()]).to_string(),
        "unexpected meta keys: y"
    );
    let no_lists = Job {
        parameterized_job: Some(Box::new(ParameterizedJobConfig::default())),
        ..parent("", &[], &[])
    };
    assert!(matches!(
        dispatched_child(&no_lists, &request(b"", &[("k", "v")]), NOW, "1"),
        Err(DispatchError::MetaUnexpected(_))
    ));
}

// req: API-003 (a parent that is not parameterized, or stopped, is not
// dispatched)
#[test]
fn a_non_parameterized_or_stopped_parent_is_refused() {
    let plain = Job {
        parameterized_job: None,
        ..parent("", &[], &[])
    };
    assert_eq!(
        dispatched_child(&plain, &request(b"", &[]), NOW, "1"),
        Err(DispatchError::NotParameterized)
    );
    let p = parent("", &[], &[]);
    let child = dispatched_child(&p, &request(b"", &[]), NOW, "1").unwrap();
    assert_eq!(
        dispatched_child(&child, &request(b"", &[]), NOW, "2"),
        Err(DispatchError::NotParameterized),
        "a dispatched child is not dispatched from"
    );
    let stopped = Job {
        stop: true,
        ..parent("", &[], &[])
    };
    assert_eq!(
        dispatched_child(&stopped, &request(b"", &[]), NOW, "1"),
        Err(DispatchError::Stopped)
    );
    assert_eq!(
        DispatchError::NotParameterized.to_string(),
        "job is not parameterized"
    );
    assert_eq!(
        DispatchError::Stopped.to_string(),
        "can't dispatch a stopped job"
    );
}

// req: API-001 (a dispatched child keeps its parent's block, Q120)
#[test]
fn a_dispatched_child_keeps_the_parameterized_block() {
    let p = parent("optional", &[], &[]);
    let child = dispatched_child(&p, &request(b"", &[]), 0, "abcd1234").unwrap();
    assert_eq!(child.parameterized_job, p.parameterized_job);
    assert!(child.dispatched);
    assert_eq!(child.parent_id, p.id);
}
