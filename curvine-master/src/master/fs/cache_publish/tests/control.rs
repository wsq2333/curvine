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

use super::*;
use crate::master::read_through::service::Control;
use curvine_proto::{ReadThroughOutcome as Why, RtControl, RtOp::*, READ_THROUGH_PROTOCOL};
use curvine_rpc::read_through_auth::Pair::{ClientMaster, WorkerMaster};

fn registered(fs: &MasterFilesystem, mount: &EligibleMount) -> Control {
    worker(fs);
    let mut control = Control::new(fs.clone(), mount.clone(), 1);
    control.dispatch(WorkerMaster, &message()).unwrap();
    control
}

fn message() -> RtControl {
    RtControl {
        op: RtRegister as i32,
        protocol: READ_THROUGH_PROTOCOL,
        worker: 1,
        session: "s".into(),
        ..Default::default()
    }
}

fn claimed(
    c: &mut Control,
    fs: &MasterFilesystem,
    m: &EligibleMount,
    id: u64,
    path: &str,
) -> RtControl {
    let (_, mut req) = read_request(fs, m, id, 42, 1, "s");
    req.path = path.into();
    let mut q = message();
    q.op = RtClaim as i32;
    q.ticket = c.acquire(&req).unwrap().grant.unwrap().ticket;
    c.dispatch(WorkerMaster, &q).unwrap();
    q.op = RtPrepare as i32;
    q.verified = Some(req);
    q
}

fn abandon(q: &RtControl) -> RtControl {
    RtControl {
        ticket: q.ticket.clone(),
        op: RtAbandonPrepare as i32,
        ..message()
    }
}

#[test]
fn read_through_control_abandon_orders_and_expiry() {
    let (fs, mount) = setup();
    let mut c = registered(&fs, &mount);
    let p = claimed(&mut c, &fs, &mount, 1, "/cache/early");
    let early = abandon(&p);
    assert!(c.dispatch(ClientMaster, &early).is_err());
    let reply = c.dispatch(WorkerMaster, &early).unwrap();
    assert_eq!(c.dispatch(WorkerMaster, &p), Err(Why::RtStale));
    let p = claimed(&mut c, &fs, &mount, 2, "/cache/late");
    let allocated = c.dispatch(WorkerMaster, &p).unwrap();
    assert_eq!(c.dispatch(WorkerMaster, &early).unwrap(), reply);
    let late = abandon(&p);
    let mut old = late.clone();
    old.session = "old".into();
    assert!(c.dispatch(WorkerMaster, &old).is_err());
    let mut wrong = late.clone();
    wrong.ticket.push('x');
    assert!(c.dispatch(WorkerMaster, &wrong).is_err());
    // Lost compensation and Finish alone cannot certify writer exit.
    c.dispatch(
        WorkerMaster,
        &RtControl {
            op: RtFinish as i32,
            ..late.clone()
        },
    )
    .unwrap();
    c.expire_reads();
    let next = claimed(&mut c, &fs, &mount, 3, "/cache/next");
    assert_eq!(c.dispatch(WorkerMaster, &next), Err(Why::RtBusy));
    let result = c.dispatch(WorkerMaster, &late).unwrap();
    assert_eq!(c.dispatch(WorkerMaster, &late).unwrap(), result);
    let successor = c.dispatch(WorkerMaster, &next).unwrap();
    assert_ne!(allocated.block, successor.block);
    assert_eq!(c.dispatch(WorkerMaster, &p), Err(Why::RtStale));
    let _ = c.dispatch(WorkerMaster, &late);
    assert_eq!(
        c.dispatch(WorkerMaster, &next).unwrap().block,
        successor.block
    );
    c.dispatch(WorkerMaster, &abandon(&next)).unwrap();
}
