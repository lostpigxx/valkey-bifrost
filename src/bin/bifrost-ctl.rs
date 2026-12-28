//! Offline control plane. Intentionally not registered as Valkey commands.
use bifrost::{
    storage::{shards, Archive, Store, MAX_ARCHIVE_BYTES},
    Owner,
};
use std::{env, process::ExitCode, time::Duration};
use std::{fs::File, io::Read, path::Path};
const USAGE: &str = "usage: bifrost-ctl PD[,PD...] SLOT [EXPECTED_OWNER EXPECTED_EPOCH NEW_OWNER | sweep OWNER EPOCH | check OWNER EPOCH]
       bifrost-ctl recovery-status PD
       bifrost-ctl export PD FILE
       bifrost-ctl verify [PD] FILE
       bifrost-ctl import PD FILE
       bifrost-ctl export-shards PD FILE
       bifrost-ctl resume-export PD FILE
       bifrost-ctl resume-import PD FILE";

fn owner_number(s: &str) -> Result<u64, &'static str> {
    s.parse().ok().filter(|n| *n > 0).ok_or(USAGE)
}

fn connect(pd: &str) -> Store {
    Store::tikv(pd.split(',').map(str::to_owned).collect(), Owner::default())
}

fn load(path: &str) -> Result<Archive, String> {
    let mut data = Vec::new();
    File::open(path)
        .and_then(|f| f.take(MAX_ARCHIVE_BYTES as u64 + 1).read_to_end(&mut data))
        .map_err(|e| format!("read {path}: {e}"))?;
    Archive::decode(&data).map_err(|e| e.message().into())
}

fn sharded(path: &str) -> bool {
    let mut header = [0; 8];
    File::open(path)
        .and_then(|mut f| f.read_exact(&mut header))
        .is_ok()
        && &header == shards::MAGIC
}

async fn run(args: &[String]) -> Result<(), String> {
    match args {
        [op, pd] if op == "recovery-status" => {
            println!(
                "{}",
                connect(pd)
                    .recovery_status()
                    .await
                    .map_err(|e| e.message())?
            );
        }
        [op, pd, path] if op == "export-shards" || op == "resume-export" => {
            let count = connect(pd)
                .export_shards(Path::new(path), op == "resume-export")
                .await?;
            println!("exported records={count}");
        }
        [op, path] if op == "verify" && sharded(path) => {
            let image = shards::load(Path::new(path))?;
            println!("verified file records={}", image.count());
        }
        [op, pd, path]
            if (op == "verify" || op == "import") && sharded(path) || op == "resume-import" =>
        {
            let image = shards::load(Path::new(path))?;
            if op == "verify" {
                if !connect(pd)
                    .verify_shards(&image)
                    .await
                    .map_err(|e| e.message())?
                {
                    return Err("ERR snapshot differs from target".into());
                }
                println!("verified target records={}", image.count());
            } else {
                connect(pd)
                    .restore_shards(&image, op == "resume-import")
                    .await
                    .map_err(|e| e.message())?;
                println!("restored records={}", image.count());
            }
        }
        [op, pd, path] if op == "export" => {
            let archive = connect(pd).export().await.map_err(|e| e.message())?;
            shards::publish(Path::new(path), &archive.encode())
                .await
                .map_err(|e| format!("create {path}: {e}"))?;
            println!("exported records={}", archive.count());
        }
        [op, path] if op == "verify" => {
            println!("verified file records={}", load(path)?.count());
        }
        [op, pd, path] if op == "verify" => {
            let archive = load(path)?;
            if connect(pd).export().await.map_err(|e| e.message())? != archive {
                return Err("ERR snapshot differs from target".into());
            }
            println!("verified target records={}", archive.count());
        }
        [op, pd, path] if op == "import" => {
            let archive = load(path)?;
            let count = archive.count();
            connect(pd)
                .restore(archive)
                .await
                .map_err(|e| e.message())?;
            println!("restored records={count}");
        }
        _ => slot_command(args).await?,
    }
    Ok(())
}

async fn slot_command(args: &[String]) -> Result<(), &'static str> {
    let [pd, slot, rest @ ..] = args else {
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
        [action, id, epoch] if action == "sweep" || action == "check" => {
            let store = Store::tikv(
                endpoints,
                Owner {
                    id: owner_number(id)?,
                    epoch: owner_number(epoch)?,
                },
            );
            if action == "check" {
                let (records, retired) = store.check(slot).await.map_err(|e| e.message())?;
                println!("slot={slot} checked records={records} retired={retired}");
                return Ok(());
            }
            let [data, receipts, fields] =
                store.sweep_details(slot).await.map_err(|e| e.message())?;
            print!("slot={slot} data_deleted={data} receipts_deleted={receipts}");
            if fields != 0 {
                print!(" fields_deleted={fields}");
            }
            println!();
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
    let args: Vec<_> = env::args().skip(1).collect();
    let maintenance = matches!(
        args.first().map(String::as_str),
        Some("export" | "verify" | "import" | "export-shards" | "resume-export" | "resume-import")
    ) || args.get(2).is_some_and(|s| s == "sweep");
    let limit = Duration::from_secs(if maintenance { 300 } else { 10 });
    match tokio::time::timeout(limit, run(&args)).await {
        Ok(Ok(())) => return ExitCode::SUCCESS,
        Ok(Err(e)) => eprintln!("{e}"),
        Err(_) => eprintln!("UNKNOWN control operation outcome, verify target before retrying"),
    }
    ExitCode::FAILURE
}
