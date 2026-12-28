// Copyright 2025 OPPO.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Role-separated, one-connection proof for isolated PoC networks.
//! No confidentiality or protection from an active relay. Never use on the
//! ordinary RPC ports. Callers bound connect/handshake time and concurrency.
use ring::{
    hmac,
    rand::{SecureRandom, SystemRandom},
};
use std::{
    io::{self, ErrorKind},
    path::Path,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(u8)]
pub enum Pair {
    ClientMaster = 1,
    WorkerMaster = 2,
    ClientWorker = 3,
}

#[derive(Clone)]
pub struct Key {
    pair: Pair,
    mac: hmac::Key,
}

fn denied() -> io::Error {
    ErrorKind::PermissionDenied.into()
}

impl Key {
    pub fn load(dir: &Path, pair: Pair) -> io::Result<Self> {
        let name = match pair {
            Pair::ClientMaster => "client-master",
            Pair::WorkerMaster => "worker-master",
            Pair::ClientWorker => "client-worker",
        };
        let bytes = std::fs::read(dir.join(name)).map_err(|_| denied())?;
        if bytes.len() != 32 {
            return Err(denied());
        }
        Ok(Self {
            pair,
            mac: hmac::Key::new(hmac::HMAC_SHA256, &bytes),
        })
    }
    fn nonce() -> io::Result<[u8; 32]> {
        let mut buf = [0; 32];
        SystemRandom::new().fill(&mut buf).map_err(|_| denied())?;
        Ok(buf)
    }
    fn transcript(&self, client: &[u8], server: &[u8], context: &[u8]) -> Vec<u8> {
        [
            b"cv-rt-v1".as_slice(),
            &[self.pair as u8],
            client,
            server,
            context,
        ]
        .concat()
    }
    pub async fn connect(&self, mut io: TcpStream, context: &[u8]) -> io::Result<TcpStream> {
        let c = Self::nonce()?;
        io.set_nodelay(true)?;
        io.write_all(&[self.pair as u8]).await?;
        io.write_all(&c).await?;
        let mut s = [0; 32];
        io.read_exact(&mut s).await?;
        let mut proof = [0; 32];
        io.read_exact(&mut proof).await?;
        let mut data = self.transcript(&c, &s, context);
        hmac::verify(&self.mac, &data, &proof).map_err(|_| denied())?;
        data.push(1);
        io.write_all(hmac::sign(&self.mac, &data).as_ref()).await?;
        Ok(io)
    }
    pub async fn accept(
        mut io: TcpStream,
        keys: &[Key],
        context: &[u8],
    ) -> io::Result<(TcpStream, Pair)> {
        io.set_nodelay(true)?;
        let role = io.read_u8().await?;
        let key = keys
            .iter()
            .find(|k| k.pair as u8 == role)
            .ok_or_else(denied)?;
        let mut c = [0; 32];
        io.read_exact(&mut c).await?;
        let s = Self::nonce()?;
        let mut data = key.transcript(&c, &s, context);
        io.write_all(&s).await?;
        io.write_all(hmac::sign(&key.mac, &data).as_ref()).await?;
        data.push(1);
        let mut proof = [0; 32];
        io.read_exact(&mut proof).await?;
        hmac::verify(&key.mac, &data, &proof).map_err(|_| denied())?;
        Ok((io, key.pair))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn read_through_binds_peer_session_and_role() {
        let key = Key {
            pair: Pair::ClientWorker,
            mac: hmac::Key::new(hmac::HMAC_SHA256, &Key::nonce().unwrap()),
        };
        for (pair, context, ok) in [
            (Pair::ClientWorker, "session", true),
            (Pair::ClientWorker, "old", false),
            (Pair::ClientMaster, "session", false),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let mut client = key.clone();
            client.pair = pair;
            let (a, b) = tokio::join!(
                async {
                    client
                        .connect(TcpStream::connect(addr).await.unwrap(), context.as_bytes())
                        .await
                },
                async {
                    Key::accept(
                        listener.accept().await.unwrap().0,
                        std::slice::from_ref(&key),
                        b"session",
                    )
                    .await
                }
            );
            assert_eq!(a.is_ok(), ok);
            assert_eq!(b.is_ok(), ok);
        }
    }
}
