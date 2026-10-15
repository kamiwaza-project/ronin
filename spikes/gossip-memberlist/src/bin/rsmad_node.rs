//! rsmad-node --name rust1 --bind ADDR [--advertise ADDR] [--join ADDR] [--key B64] [--serf [--tag k=v]...] [--secs N]
use std::collections::BTreeMap;
use std::time::Duration;

use base64::Engine;
use spike_gossip_memberlist::node::{Config, Node, log};

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let opt = |name: &str| {
        args.iter()
            .position(|a| a == name)
            .and_then(|i| args.get(i + 1))
            .cloned()
    };
    let flag = |name: &str| args.iter().any(|a| a == name);
    let keys = opt("--key")
        .map(|k| {
            vec![
                base64::engine::general_purpose::STANDARD
                    .decode(k)
                    .expect("key"),
            ]
        })
        .unwrap_or_default();
    // --tag k=v replaces the default Serf tags.
    let tags: BTreeMap<String, String> = args
        .windows(2)
        .filter(|w| w[0] == "--tag")
        .filter_map(|w| {
            w[1].split_once('=')
                .map(|(k, v)| (k.to_string(), v.to_string()))
        })
        .collect();
    let serf_tags = flag("--serf").then(|| {
        if tags.is_empty() {
            BTreeMap::from([
                ("role".to_string(), "nomad".to_string()),
                ("region".to_string(), "global".to_string()),
                ("dc".to_string(), "dc1".to_string()),
                ("build".to_string(), "rsmad-spike".to_string()),
            ])
        } else {
            tags
        }
    });
    let cfg = Config {
        name: opt("--name").unwrap_or_else(|| "rust1".into()),
        bind: opt("--bind")
            .unwrap_or_else(|| "127.0.0.1:17950".into())
            .parse()
            .expect("bind"),
        advertise: opt("--advertise").map(|a| a.parse().expect("advertise")),
        keys,
        serf_tags,
    };
    let node = Node::start(cfg).await.expect("start");
    if let Some(peer) = opt("--join") {
        match node.join(peer.parse().expect("join addr")).await {
            Ok(n) => log("joined", format!("{peer}: {n} remote nodes")),
            Err(e) => log("join-error", e),
        }
    }
    let secs = opt("--secs").and_then(|s| s.parse().ok()).unwrap_or(8);
    tokio::time::sleep(Duration::from_secs(secs)).await;
    log("members", format!("{:?}", node.members()));
}
