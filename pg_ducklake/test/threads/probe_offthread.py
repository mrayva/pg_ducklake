# gdb probe: counts Postgres entry points reached from threads other than the backend main thread.
# Usage: sudo gdb -p <backend pid> -batch -x probe_offthread.py -ex continue   (run a workload in that backend)
# Expect no off-main SPI_connect/SPI_execute/BeginInternalSubTransaction entries once ducklake runs Postgres
# calls through pgddb::RunOnBackendThread; PostgresTableReader heap scans are still reported.
import gdb, os, collections
pid = gdb.selected_inferior().pid
hits = collections.Counter(); tot = collections.Counter()
class BP(gdb.Breakpoint):
    def stop(self):
        t = gdb.selected_thread()
        name = self.location
        tot[name]+=1
        if t.ptid[1] != pid:
            try:
                fr = gdb.newest_frame(); fn=[]
                f = fr.older()
                n=0
                while f is not None and n<40:
                    s = f.name() or '?'
                    fn.append(s); f=f.older(); n+=1
                key = name+" <- "+" < ".join(x for x in fn if x.startswith(('duckdb','pgducklake','pgddb','ducklake','Duck','Postgres','Pg','Ducklake')) )[:600]
            except Exception as e:
                key = name+" ERR "+str(e)
            hits[key]+=1
        return False
for fnn in ("SPI_connect","SPI_execute","SPI_execute_with_args","SPI_exec","heap_beginscan","table_beginscan_catalog","index_beginscan","GetTransactionSnapshot","BeginInternalSubTransaction","SetConfigOption","set_config_option","heap_getnext"):
    try: BP(fnn)
    except Exception as e: print("bp fail",fnn,e)
def done(ev):
    print("=== TOTAL calls per fn:", dict(tot))
    print("=== OFF-MAIN-THREAD call sites:")
    for k,v in hits.most_common(40): print(v, k)
gdb.events.exited.connect(done)
