//! Filter fields of the generated wire types (API-003, API-005). The filter
//! grammar and evaluation are tested in `kiyome-bexpr`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod known_fields {
    use ronin_structs::filter::fields_of;
    use ronin_structs::{Evaluation, Job};

    // req: API-005 (a type's known fields are its wire keys, omitempty
    // ones included)
    #[test]
    fn fields_of_names_every_wire_key() {
        let job = fields_of::<Job>();
        for key in ["ID", "ParentID", "Payload", "Meta", "TaskGroups", "Version"] {
            assert!(job.contains(&key), "{key}");
        }
        assert!(!job.contains(&"JobSummary"), "a stub's key, not the job's");
        let eval = fields_of::<Evaluation>();
        assert!(eval.contains(&"DeploymentID") && eval.contains(&"NextEval"));
        assert!(!eval.contains(&"id"), "wire keys, not field names");
        assert!(fields_of::<String>().is_empty(), "no struct, no fields");
    }
}

mod filter_types {
    use ronin_structs::filter::fields_of;
    use ronin_structs::{Allocation, Deployment, Evaluation, Job, Namespace, Node, NodePool};
    use serde::de::DeserializeOwned;

    /// The generated wire types: their `Serialize` impls name every key
    /// the wire can carry, omitempty ones included.
    const GENERATED: &str = include_str!("../src/generated.rs");

    /// Every key `T`'s `Serialize` impl can write, sorted: the
    /// `serialize_field("<key>"` calls of `impl Serialize for <name>`.
    fn serialized_keys(name: &str) -> Vec<String> {
        let head = format!("\nimpl Serialize for {name} {{\n");
        let start = GENERATED
            .find(&head)
            .unwrap_or_else(|| panic!("{name}: no impl"));
        let body = &GENERATED[start + head.len()..];
        let body = &body[..body.find("\n}\n").unwrap()];
        let mut keys: Vec<String> = body
            .split("serialize_field(")
            .skip(1)
            .map(|call| {
                let call = call.trim_start();
                let key = call.strip_prefix('"').unwrap();
                key[..key.find('"').unwrap()].to_owned()
            })
            .collect();
        keys.sort();
        keys
    }

    /// `fields_of::<T>()` names exactly the keys `T` can serialize.
    fn assert_known<T: DeserializeOwned>(name: &str) -> usize {
        let mut known: Vec<String> = fields_of::<T>().iter().map(|k| (*k).to_owned()).collect();
        known.sort();
        let wire = serialized_keys(name);
        assert!(!wire.is_empty(), "{name}: no keys found");
        assert_eq!(known, wire, "{name}: fields_of differs from the wire keys");
        wire.len()
    }

    // req: API-003 (a filter's known fields are exactly the keys a list
    // route's item can serialize, omitempty ones included, for the seven
    // types list_stubs and list_page filter; plan Q132)
    #[test]
    fn every_serialized_key_of_a_filtered_type_is_known() {
        assert_eq!(assert_known::<Job>("Job"), 38);
        assert_eq!(assert_known::<Evaluation>("Evaluation"), 31);
        assert_eq!(assert_known::<Allocation>("Allocation"), 37);
        assert_eq!(assert_known::<Deployment>("Deployment"), 16);
        assert_eq!(assert_known::<Namespace>("Namespace"), 13);
        assert_eq!(assert_known::<Node>("Node"), 37);
        assert_eq!(assert_known::<NodePool>("NodePool"), 8);
    }
}
