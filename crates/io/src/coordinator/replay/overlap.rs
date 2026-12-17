//! Admission-time dependencies in the original capture, before replay batching.
use super::*;
use serde::Serialize;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
enum Dependency {
    Alone,
    OtherForks,
    SameForkReads,
    DisjointReadWrite,
    DisjointWrites,
    RangeConflict,
    DurableWrite,
    Growth,
    Sync,
    OtherControl,
}

fn classify(h: Header, previous: &[Header]) -> Dependency {
    use Dependency::*;
    if previous.is_empty() {
        return Alone;
    }
    // Capture stores pending ordinals in client order, not admission order.
    if let Some(first) = previous
        .iter()
        .filter(|p| p.operation.page_operation().is_none())
        .min_by_key(|p| p.request_id)
    {
        return match first.operation {
            Operation::Sync => Sync,
            Operation::Extend | Operation::ZeroExtend => Growth,
            _ => OtherControl,
        };
    }
    previous
        .iter()
        .filter(|p| p.relation == h.relation)
        .map(|p| {
            if h.operation == Operation::Read && p.operation == Operation::Read {
                SameForkReads
            } else if h.operation == Operation::Write || p.operation == Operation::Write {
                // A durable write syncs the object and clears its dirty flag.
                DurableWrite
            } else if h.block < p.block + p.count && p.block < h.block + h.count {
                RangeConflict
            } else if h.operation == Operation::Read || p.operation == Operation::Read {
                DisjointReadWrite
            } else {
                DisjointWrites
            }
        })
        // Keep the strongest constraint across *all* earlier outstanding requests.
        .max()
        .unwrap_or(OtherForks)
}

#[derive(Default, Serialize)]
struct Admissions {
    count: usize,
    reads: usize,
    one_predecessor: usize,
}

#[test]
#[ignore = "requires PG_SPD_REPLAY_INPUT from a four-client update capture"]
fn analyze_admissions() -> io::Result<()> {
    let input = path_var("PG_SPD_REPLAY_INPUT")?;
    let plan = Plan::load(&input)?;
    let captured = &plan.steps[..plan.steps.len() - 1]; // Exclude the replay-only final Sync.
    let mut counts = BTreeMap::<Dependency, Admissions>::new();
    let mut previous = Vec::new();
    for step in captured {
        if step.h.operation.page_operation().is_none() {
            continue;
        }
        previous.clear();
        previous.extend(step.outstanding.iter().map(|&i| captured[i].h));
        let entry = counts.entry(classify(step.h, &previous)).or_default();
        entry.count += 1;
        entry.reads += usize::from(step.h.operation == Operation::Read);
        entry.one_predecessor += usize::from(previous.len() == 1);
    }
    let report = json!({"input": input, "requests": captured.len(), "page_admissions": counts});
    println!("admission_overlap {report}");
    Ok(())
}

#[test]
fn compare_whole_ranges_against_every_pending_request() {
    use Dependency::*;
    use pg_spd_protocol::Fork;
    let mut read = Header::request(
        Operation::Read,
        StoreIdentity {
            cluster_id: 1,
            page_size: 8192,
        },
        1,
    );
    read.relation = Some(RelationId {
        tablespace: 1,
        database: 2,
        relfilenumber: 3,
        fork: Fork::Main,
    });
    read.block = 10;
    read.count = 3;
    let mut other = read;
    other.relation.as_mut().unwrap().fork = Fork::VisibilityMap;
    let mut write = Header {
        operation: Operation::BufferedWrite,
        block: 7,
        ..read
    };
    assert_eq!(classify(read, &[other]), OtherForks);
    assert_eq!(classify(read, &[read]), SameForkReads);
    assert_eq!(classify(read, &[write]), DisjointReadWrite);
    assert_eq!(classify(write, &[read]), DisjointReadWrite);
    let adjacent = Header {
        operation: Operation::BufferedWrite,
        ..read
    };
    assert_eq!(classify(write, &[read, adjacent]), DisjointWrites);
    let durable = Header {
        operation: Operation::Write,
        ..adjacent
    };
    assert_eq!(classify(write, &[durable]), DurableWrite);
    write.block += 1;
    assert_eq!(classify(read, &[other, write, read]), RangeConflict);
    assert_eq!(classify(write, &[read]), RangeConflict);
    assert_eq!(classify(write, &[adjacent]), RangeConflict);
    let sync = Header {
        operation: Operation::Sync,
        request_id: 2,
        ..read
    };
    let growth = Header {
        operation: Operation::ZeroExtend,
        request_id: 3,
        ..other
    };
    assert_eq!(classify(read, &[growth, write, sync]), Sync);
    assert_eq!(classify(read, &[write, growth]), Growth);
}
