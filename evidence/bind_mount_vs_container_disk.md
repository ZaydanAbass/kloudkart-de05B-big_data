# Windows bind mount versus the container's own disk (2026-12-17)

Why: the learning path warns that Windows bind mounts are slow, and the Spark UI showed 11 s of a 36 s batch spent listing 204 files (`spark_ui_batch23.md`). The supplied `docker-compose.yml` mounts the landing folder as a bind mount and I did not change it, so I could not run the whole pipeline on a Docker volume. This is a **filesystem micro-benchmark only**, not an end-to-end test.

Method: inside the Spark container (2 CPUs / 4 GB), plain Python, the same 1,000 small CSV files (the first 1,000 by name in the archive folder, which is a bind mount; copies of the same files on the container's own disk, `/tmp`, which sits on the Docker VM's disk, the same kind of storage a Docker volume uses). Each step is five repeats; median shown. Two separate sessions.

| What | Bind mount (Windows folder) | Container disk | Ratio |
|---|---|---|---|
| Stat 1,000 files (what listing does) | 1,471 ms and 1,478 ms | 7.6 ms and 5.5 ms | about 200 times slower |
| Read 1,000 files, one after another | 3,418 ms and 3,273 ms | 38.1 ms and 28.6 ms | about 100 times slower |

So on the bind mount one file costs about 1.5 ms to stat and about 3.3 ms to read; on the container disk, about 0.007 ms and 0.03 ms.

## What this supports

- The file-listing cost the Spark UI showed is consistent with the bind mount: 204 files at 1.5 ms is 0.3 s in this test, while Spark took 11 s for listing, so the bind mount does not explain all of that 11 s (Spark lists in a distributed job with a task per file, with its own scheduling cost). I cannot say what share of the 11 s is the bind mount.
- It supports the learning path's advice: a landing folder on a bind mount costs far more per file than one on a volume. For production, put the landing folder on a volume or real storage, not on a Windows folder.

## What it does not show

- **Not the end-to-end effect.** I did not run the pipeline with the landing folder on a volume, so I do not know how much of the 5-9 s median or of the folder-growth effect it would remove.
- Single-threaded Python, not Spark's parallel reads. Spark's reads of the bind mount may overlap.
- Linux file cache: the second pass over the same files may have been served from cache on both sides.
