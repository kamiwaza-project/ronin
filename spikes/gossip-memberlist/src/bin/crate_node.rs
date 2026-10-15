//! Joins a Go memberlist node with the `memberlist` crate (0.8.5).
//! Usage: spike-crate-node <bind> <go-addr>
use std::net::SocketAddr;
use std::time::Duration;

use memberlist::net::stream_layer::tcp::Tcp;
use memberlist::net::{NetTransport, NetTransportOptions};
use memberlist::proto::MaybeResolvedAddress;
use memberlist::tokio::TokioRuntime;
use memberlist::transport::resolver::socket_addr::SocketAddrResolver;
use memberlist::{Memberlist, Options};
use smol_str::SmolStr;

type Transport =
    NetTransport<SmolStr, SocketAddrResolver<TokioRuntime>, Tcp<TokioRuntime>, TokioRuntime>;

#[tokio::main]
async fn main() {
    let mut args = std::env::args().skip(1);
    let bind: SocketAddr = args.next().expect("bind").parse().expect("bind addr");
    let go: SocketAddr = args.next().expect("go addr").parse().expect("go addr");

    let mut opts = NetTransportOptions::<
        SmolStr,
        SocketAddrResolver<TokioRuntime>,
        Tcp<TokioRuntime>,
    >::with_stream_layer_options("rust1".into(), ());
    opts.add_bind_address(bind);
    let list = Memberlist::<Transport>::new(opts, Options::lan())
        .await
        .expect("create");
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        list.join(MaybeResolvedAddress::Resolved(go)),
    )
    .await;
    match result {
        Ok(Ok(addr)) => println!("{{\"event\":\"crate-join-ok\",\"addr\":\"{addr}\"}}"),
        Ok(Err(e)) => println!(
            "{{\"event\":\"crate-join-error\",\"error\":{:?}}}",
            e.to_string()
        ),
        Err(_) => println!("{{\"event\":\"crate-join-timeout\"}}"),
    }
    let members: Vec<String> = list
        .members()
        .await
        .iter()
        .map(|m| m.id().to_string())
        .collect();
    println!("{{\"event\":\"crate-members\",\"members\":{members:?}}}");
}
