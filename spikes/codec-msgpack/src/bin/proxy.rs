//! Recording TCP proxy: `proxy LISTEN UPSTREAM OUTDIR`. Each accepted
//! connection N is written to OUTDIR/N.c2s and OUTDIR/N.s2c (raw bytes).
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn pump(
    mut from: tokio::net::tcp::OwnedReadHalf,
    mut to: tokio::net::tcp::OwnedWriteHalf,
    mut log: File,
) -> std::io::Result<()> {
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = from.read(&mut buf).await?;
        if n == 0 {
            to.shutdown().await.ok();
            log.flush().await?;
            return Ok(());
        }
        log.write_all(&buf[..n]).await?;
        to.write_all(&buf[..n]).await?;
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [listen, upstream, out] =
        <[String; 3]>::try_from(args).expect("proxy LISTEN UPSTREAM OUTDIR");
    tokio::fs::create_dir_all(&out).await?;
    let listener = TcpListener::bind(&listen).await?;
    let next = Arc::new(AtomicUsize::new(0));
    eprintln!("proxy: {listen} -> {upstream}, recording to {out}");
    loop {
        let (client, peer) = listener.accept().await?;
        let id = next.fetch_add(1, Ordering::SeqCst);
        let (upstream, out) = (upstream.clone(), out.clone());
        tokio::spawn(async move {
            let server = match TcpStream::connect(&upstream).await {
                Ok(s) => s,
                Err(e) => return eprintln!("proxy: conn {id} from {peer}: {e}"),
            };
            eprintln!("proxy: conn {id} from {peer}");
            let c2s = File::create(format!("{out}/{id:03}.c2s"))
                .await
                .expect("c2s");
            let s2c = File::create(format!("{out}/{id:03}.s2c"))
                .await
                .expect("s2c");
            let (cr, cw) = client.into_split();
            let (sr, sw) = server.into_split();
            let a = tokio::spawn(pump(cr, sw, c2s));
            let b = tokio::spawn(pump(sr, cw, s2c));
            let _ = tokio::join!(a, b);
        });
    }
}
