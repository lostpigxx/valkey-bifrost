"""Same schedules over live independent business and control clusters."""
from p23_system import system
from p25_workers import routes
from p29_soak import SEEDS, block, soak


def run():
    transcripts = {}
    with system() as (root,db,logs,loc):
        for i,seed in enumerate(SEEDS):
            a,b = db[i%2],logs[1-i%2]
            group = routes(root/str(i),a,b,loc,f"system-{seed}".encode(),count=4,create=True)
            def restart(index):
                (a,b)[index].restart()
            result = block(seed,0,group,root,restart)
            transcripts[seed] = result
            print("P29 dual deployment",seed,result,flush=True)
        assert sum(node.kills for node in db)==sum(node.kills for node in logs)==8
        print("P29 16 real orders and 16 Valkey terminations on independent TiKV deployments passed")

    return transcripts


if __name__=="__main__":
    results = run()
    soak(results)
    print("P29 four shared schedules have identical order, fault and balance digests")
