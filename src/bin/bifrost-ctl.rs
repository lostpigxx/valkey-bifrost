//! Offline control plane. Intentionally not registered as Valkey commands.
use bifrost::{storage::Store, Owner};
use std::{env, process::ExitCode, time::Duration};

const USAGE: &str = "usage: bifrost-ctl PD[,PD...] SLOT [EXPECTED_OWNER EXPECTED_EPOCH NEW_OWNER | sweep OWNER EPOCH]";

fn owner_number(s: &str) -> Result<u64, &'static str> {
    s.parse().ok().filter(|n| *n > 0).ok_or(USAGE)
}

async fn run() -> Result<(), &'static str> {
    let args: Vec<_> = env::args().skip(1).collect();
    let [pd, slot, rest @ ..] = args.as_slice() else {
        return Err(USAGE);
    };
    let slot = slot
        .parse::<u16>()
        .ok()
        .filter(|n| *n < 16384)
        .ok_or(USAGE)?;
    let endpoints = pd.split(',').map(str::to_owned).collect();
    let state = match rest {
        [] => Store::tikv(endpoints, Owner::default()).status(slot).await,
        [action, id, epoch] if action == "sweep" => {
            let store = Store::tikv(
                endpoints,
                Owner {
                    id: owner_number(id)?,
                    epoch: owner_number(epoch)?,
                },
            );
            let (data, receipts) = store.sweep(slot).await.map_err(|e| e.message())?;
            println!("slot={slot} data_deleted={data} receipts_deleted={receipts}");
            return Ok(());
        }
        [id, epoch, next] => {
            let owner = Owner {
                id: owner_number(id)?,
                epoch: owner_number(epoch)?,
            };
            Store::tikv(endpoints, owner)
                .transfer(slot, owner_number(next)?)
                .await
        }
        _ => return Err(USAGE),
    }
    .map_err(|e| e.message())?;
    println!(
        "slot={} owner={} epoch={} revision={}",
        slot, state.owner.id, state.owner.epoch, state.revision
    );
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match tokio::time::timeout(
        Duration::from_secs(if env::args().nth(3).as_deref() == Some("sweep") {
            300
        } else {
            10
        }),
        run(),
    )
    .await
    {
        Ok(Ok(())) => return ExitCode::SUCCESS,
        Ok(Err(e)) => eprintln!("{e}"),
        Err(_) => eprintln!("UNKNOWN control operation outcome, inspect the slot before retrying"),
    }
    ExitCode::FAILURE
}
