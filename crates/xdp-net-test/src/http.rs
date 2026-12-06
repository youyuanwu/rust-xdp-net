use std::{
    cell::Cell,
    future::Future,
    io::{BufReader, Read, Write},
    net::{Shutdown, TcpStream},
    rc::Rc,
    thread,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures_util::stream;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{Method, Request, Response, body::Incoming};
use tower::service_fn;
use xdp_net::tcp::TcpListener;

use super::{MIB, Report};

pub(super) async fn serve(
    listener: TcpListener,
    shutdown: impl Future<Output = ()>,
) -> Result<Report> {
    let accepted = Rc::new(Cell::new(0));
    let connections = accepted.clone();
    let incoming = stream::try_unfold(listener, move |mut listener| {
        let connections = connections.clone();
        async move {
            let stream = listener.accept().await?;
            connections.set(connections.get() + 1);
            Ok::<_, std::io::Error>(Some((stream, listener)))
        }
    });
    let received = Rc::new(Cell::new(0));
    let bytes = received.clone();
    let service = service_fn(move |request: Request<Incoming>| {
        let bytes = bytes.clone();
        async move {
            ensure!(
                request.method() == Method::POST && request.uri().path() == "/echo",
                "unexpected HTTP request"
            );
            let body = Limited::new(request.into_body(), MIB)
                .collect()
                .await
                .map_err(anyhow::Error::from_boxed)
                .context("read HTTP request body")?
                .to_bytes();
            bytes.set(bytes.get() + body.len());
            Ok::<_, anyhow::Error>(Response::new(Full::<Bytes>::new(body)))
        }
    });
    http_local::serve(incoming, service)
        .http1_half_close(true)
        .with_graceful_shutdown(shutdown)
        .await
        .context("http-local HTTP/1.1 server")?;
    let accepted = accepted.get();
    println!(
        "PASS: HTTP server accepted={accepted}, closed={accepted}, received={}, echoed={}",
        received.get(),
        received.get()
    );
    // Successful shutdown has joined every accepted connection task.
    Ok(Report {
        accepted,
        closed: accepted,
        resets: 0,
    })
}

pub fn exchange(
    stream: &mut BufReader<TcpStream>,
    payload: &[u8],
    close: bool,
    pause: bool,
) -> Result<()> {
    let connection = if close { "close" } else { "keep-alive" };
    let header = format!(
        "POST /echo HTTP/1.1\r\nHost: xdp.test\r\nContent-Length: {}\r\nConnection: {connection}\r\n\r\n",
        payload.len()
    );
    for chunk in header.as_bytes().chunks(7) {
        stream.get_mut().write_all(chunk)?;
    }
    for chunk in payload.chunks(4096) {
        stream.get_mut().write_all(chunk)?;
    }
    if close {
        stream.get_ref().shutdown(Shutdown::Write)?;
    }
    if pause {
        thread::sleep(Duration::from_millis(250));
    }
    let mut header = Vec::new();
    while !header.ends_with(b"\r\n\r\n") {
        ensure!(header.len() < 8192, "HTTP response headers exceed 8 KiB");
        let mut byte = [0];
        stream.read_exact(&mut byte)?;
        header.push(byte[0]);
    }
    let header = std::str::from_utf8(&header)?;
    let mut lines = header.split("\r\n");
    ensure!(
        lines.next() == Some("HTTP/1.1 200 OK"),
        "unexpected HTTP status: {header:?}"
    );
    let mut length = None;
    for line in lines.filter(|line| !line.is_empty()) {
        let (name, value) = line.split_once(':').context("malformed HTTP header")?;
        ensure!(
            !name.eq_ignore_ascii_case("transfer-encoding"),
            "expected fixed-length HTTP response"
        );
        if name.eq_ignore_ascii_case("content-length") {
            ensure!(length.is_none(), "duplicate HTTP Content-Length");
            length = Some(value.trim().parse::<usize>()?);
        }
    }
    ensure!(
        length == Some(payload.len()),
        "incorrect HTTP response length: {length:?}, expected {}",
        payload.len()
    );
    let mut body = vec![0; payload.len()];
    stream.read_exact(&mut body)?;
    ensure!(body == payload, "HTTP response body differs from request");
    if close {
        let mut byte = [0];
        ensure!(
            stream.read(&mut byte)? == 0,
            "HTTP connection did not close"
        );
    }
    Ok(())
}
