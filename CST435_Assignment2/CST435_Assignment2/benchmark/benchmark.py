"""CST435 Assignment 2 - Member 4: performance testing.

Measures the sequential program and the Hadoop Streaming job the same way,
checks every output, then calculates speedup and efficiency and draws graphs.
Only the Python standard library is needed.

  python benchmark.py full --workers 1 2 3     (everything, about 30 minutes)
  python benchmark.py report                   (only redo the table and graphs)

"full" starts a fresh cluster from ../docker for every worker count, times the
sequential program inside the namenode container, and then times the Hadoop job.
One worker = one datanode + one nodemanager. Single steps, on a running cluster:

  python benchmark.py sequential --container docker-namenode-1
  python benchmark.py hadoop     --container docker-namenode-1 --workers 2

All measurements are appended to results/raw_runs.csv. "report" uses the latest
batch of each configuration and never fills in a value that was not measured.
"""
import argparse
import csv
import datetime
import html
import os
import re
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent
GROUP = BASE.parent.parent          # folder that holds every member's folder
DOCKER = ["docker"]
WORK = "/tmp/cst435_bench"          # working folder inside the container
FIELDS = ["batch", "environment", "config", "workers", "partitions", "run",
          "wall_s", "internal_s", "map_tasks", "output_ok"]

# Runs a command and prints its wall time. It runs next to the program being
# measured, so the "docker exec" overhead is not part of any result.
TIMER = ("import subprocess,sys,time;t=time.perf_counter();"
         "p=subprocess.run(sys.argv[1:],stdout=subprocess.PIPE,stderr=subprocess.STDOUT);"
         "w=time.perf_counter()-t;sys.stdout.buffer.write(p.stdout);"
         "print('\\nWALL_SECONDS=%.9f'%w);sys.exit(p.returncode)")


def find(relative):
    """Find a group file in the merged project, or in another member's folder."""
    if (BASE / relative).exists():
        return BASE / relative
    for hit in sorted(GROUP.glob("*/CST435_Assignment2/" + relative)):
        return hit
    sys.exit("Cannot find %s in %s or the other members' folders." % (relative, BASE))


def run(cmd):
    p = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                       encoding="utf-8", errors="replace")
    if p.returncode:
        sys.exit("Command failed: %s\n%s" % (" ".join(map(str, cmd))[:300], p.stdout[-3000:]))
    return p.stdout


def inside(container, *cmd):
    return run(DOCKER + ["exec", container] + list(cmd))


def copy_in(container, source, target):
    run(DOCKER + ["cp", str(source), "%s:%s" % (container, target)])


def seconds(pattern, text):
    m = re.search(pattern, text)
    if not m:
        sys.exit("No timing found in the program output:\n" + text[-1500:])
    return float(m.group(1))


def parse_results(text):
    return dict(line.split("\t", 1) for line in text.replace("\r", "").split("\n") if "\t" in line)


def expected():
    return parse_results(find("results/sequential_output.tsv").read_text(encoding="utf-8"))


def save(rows, results):
    results.mkdir(parents=True, exist_ok=True)
    path = results / "raw_runs.csv"
    new = not path.exists()
    with path.open("a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, FIELDS)
        if new:
            w.writeheader()
        w.writerows(rows)
    print("Saved %d runs to %s" % (len(rows), path))


def new_row(args, **values):
    row = dict.fromkeys(FIELDS, "")
    row.update(batch=args.batch, environment="container" if args.container else "laptop", **values)
    return row


def sequential(args):
    program, data, want = find("sequential/sequential.py"), find("dataset/student_cleaned.csv"), expected()
    rows = []
    with tempfile.TemporaryDirectory() as tmp:
        # A copy is used because sequential.py writes into its own results folder.
        if args.container:
            root = WORK + "/seq"
            inside(args.container, "mkdir", "-p", root + "/sequential", root + "/dataset")
            copy_in(args.container, program, root + "/sequential/sequential.py")
            copy_in(args.container, data, root + "/dataset/student_cleaned.csv")
        else:
            root = tmp
            for folder, source in (("sequential", program), ("dataset", data)):
                os.makedirs(os.path.join(root, folder))
                shutil.copy(str(source), os.path.join(root, folder))
        for i in range(args.runs + 1):      # run 0 is a warm-up and is not saved
            if args.container:
                out = inside(args.container, "python3", "-c", TIMER, "python3", root + "/sequential/sequential.py")
                result = inside(args.container, "cat", root + "/results/sequential_output.tsv")
            else:
                out = run([sys.executable, "-c", TIMER, sys.executable,
                           os.path.join(root, "sequential", "sequential.py")])
                result = Path(root, "results", "sequential_output.tsv").read_text(encoding="utf-8")
            if i == 0:
                continue
            row = new_row(args, config="sequential", workers=0, partitions=1, run=i,
                          wall_s="%.6f" % seconds(r"WALL_SECONDS=([\d.]+)", out),
                          internal_s="%.6f" % seconds(r"Execution time: ([\d.]+)", out),
                          output_ok=parse_results(result) == want)
            print("sequential run %d: %s s (inside the program: %s s), output correct: %s"
                  % (i, row["wall_s"], row["internal_s"], row["output_ok"]), flush=True)
            rows.append(row)
    save(rows, args.results)


def hadoop(args):
    c, hdp, want = args.container, args.hadoop, expected()
    local = args.workers == 0
    if not local:
        nodes = inside(c, hdp.replace("bin/hadoop", "bin/yarn"), "node", "-list")
        live = len(re.findall(r"\sRUNNING\s", nodes))
        if live != args.workers:
            sys.exit("--workers %d was given but YARN reports %d running worker(s). "
                     "Start the right number first.\n%s" % (args.workers, live, nodes[-1500:]))
    inside(c, "mkdir", "-p", WORK)
    copy_in(c, find("dataset/student_cleaned.csv"), WORK + "/student_cleaned.csv")
    for name in ("mapper.py", "reducer.py"):
        copy_in(c, find("mapreduce/" + name), WORK + "/" + name)
    fs_in, fs_out = WORK + "/hin", WORK + "/hout"
    inside(c, "bash", "-c", "%s fs -rm -r -f %s; %s fs -mkdir -p %s && %s fs -put %s/student_cleaned.csv %s/"
           % (hdp, fs_in, hdp, fs_in, hdp, WORK, fs_in))
    jar = inside(c, "bash", "-c", "ls %s/share/hadoop/tools/lib/hadoop-streaming-*.jar | head -1"
                 % hdp.replace("/bin/hadoop", "")).strip()
    name = "hadoop-local" if local else "hadoop"
    rows = []
    for i in range(args.runs + 1):          # run 0 is a warm-up and is not saved
        inside(c, hdp, "fs", "-rm", "-r", "-f", fs_out)
        out = inside(c, "python3", "-c", TIMER, hdp, "jar", jar,
                     "-D", "mapreduce.job.maps=%d" % args.partitions,
                     "-D", "mapreduce.job.reduces=1",
                     "-files", "%s/mapper.py,%s/reducer.py" % (WORK, WORK),
                     "-input", fs_in, "-output", fs_out,
                     "-mapper", "python3 mapper.py", "-reducer", "python3 reducer.py")
        if ("job_local" in out) != local:
            sys.exit("The job ran %s. Use --workers 0 for a single container without YARN."
                     % ("in LocalJobRunner, not on the workers" if not local else "on YARN"))
        maps = re.search(r"Launched map tasks=(\d+)", out) or re.search(r"number of splits:\s*(\d+)", out)
        result = inside(c, "bash", "-c", "%s fs -cat '%s/part-*'" % (hdp, fs_out))
        row = new_row(args, config=name, workers=args.workers, partitions=args.partitions, run=i,
                      wall_s="%.6f" % seconds(r"WALL_SECONDS=([\d.]+)", out),
                      map_tasks=maps.group(1) if maps else "", output_ok=parse_results(result) == want)
        print("%s, %d worker(s), %s: %s s, map tasks: %s, output correct: %s"
              % (name, args.workers, "run %d" % i if i else "warm-up", row["wall_s"], row["map_tasks"], row["output_ok"]), flush=True)
        if i == 0:
            continue
        rows.append(row)
    save(rows, args.results)


def start_cluster(folder, workers, hdp):
    """Start a fresh cluster and return the name of the namenode container."""
    compose = DOCKER + ["compose", "--project-directory", str(folder), "-f", str(folder / "docker-compose.yaml")]
    run(compose + ["down"])
    run(compose + ["up", "-d", "--scale", "datanode=%d" % workers, "--scale", "nodemanager=%d" % workers])
    container = run(compose + ["ps", "-q", "namenode"]).strip()
    counts = {"datanodes": (hdp.replace("bin/hadoop", "bin/hdfs") + " dfsadmin -report", r"Live datanodes \((\d+)\)"),
              "nodemanagers": (hdp.replace("bin/hadoop", "bin/yarn") + " node -list", r"Total Nodes:\s*(\d+)")}
    deadline = time.time() + 240
    for what, (command, pattern) in counts.items():
        while True:
            p = subprocess.run(DOCKER + ["exec", container, "bash", "-c", command], stdout=subprocess.PIPE,
                               stderr=subprocess.STDOUT, encoding="utf-8", errors="replace")
            m = re.search(pattern, p.stdout)
            if m and int(m.group(1)) == workers:
                break
            if time.time() > deadline:
                sys.exit("The cluster did not get %d %s in 4 minutes:\n%s" % (workers, what, p.stdout[-1500:]))
            time.sleep(3)
    inside(container, hdp.replace("bin/hadoop", "bin/hdfs"), "dfsadmin", "-safemode", "wait")
    print("Cluster is ready with %d worker(s)." % workers, flush=True)
    return container


def full(args):
    counts = args.workers
    for n, workers in enumerate(counts):
        args.container, args.workers = start_cluster(args.compose, workers, args.hadoop), workers
        if n == 0:
            sequential(args)
        hadoop(args)
    report(args)


# ---------------------------------------------------------------- report

def summarise(path):
    groups = {}
    with path.open(encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f):
            groups.setdefault((r["environment"], r["config"], int(r["workers"])), {}).setdefault(r["batch"], []).append(r)
    rows = []
    for (env, config, workers), batches in sorted(groups.items()):
        runs = batches[max(batches)]
        if any(r["output_ok"] != "True" for r in runs):
            print("Skipped %s/%s/%d workers: some outputs were wrong." % (env, config, workers))
            continue
        t = [float(r["wall_s"]) for r in runs]
        rows.append(dict(environment=env, config=config, workers=workers, partitions=int(runs[0]["partitions"]),
                         runs=len(t), mean_s=statistics.mean(t), median_s=statistics.median(t),
                         min_s=min(t), max_s=max(t), stdev_s=statistics.stdev(t) if len(t) > 1 else 0.0))
    by = {(r["environment"], r["config"], r["workers"]): r for r in rows}
    seq = by.get(("container", "sequential", 0))
    one = by.get(("container", "hadoop", 1))
    for r in rows:
        r["speedup_vs_sequential"] = r["efficiency_vs_sequential"] = r["speedup_vs_1_worker"] = r["efficiency_vs_1_worker"] = ""
        if r["config"] == "hadoop":         # only compare runs from the same container setup
            if seq:
                r["speedup_vs_sequential"] = seq["mean_s"] / r["mean_s"]
                r["efficiency_vs_sequential"] = r["speedup_vs_sequential"] / r["workers"]
            if one and one["partitions"] == r["partitions"]:
                r["speedup_vs_1_worker"] = one["mean_s"] / r["mean_s"]
                r["efficiency_vs_1_worker"] = r["speedup_vs_1_worker"] / r["workers"]
        elif r["config"] == "hadoop-local" and seq:
            r["speedup_vs_sequential"] = seq["mean_s"] / r["mean_s"]
    return rows


def label(r):
    if r["config"] == "sequential":
        return "Sequential (laptop)" if r["environment"] == "laptop" else "Sequential"
    if r["config"] == "hadoop-local":
        return "Hadoop, single container"
    return "Hadoop, %d worker%s" % (r["workers"], "" if r["workers"] == 1 else "s")


INK, MUTED, GRID, BLUE = "#191919", "#666666", "#e3e3e3", "#257de0"


def text(x, y, s, size=13, fill=INK, anchor="start", weight="normal"):
    return ('<text x="%.1f" y="%.1f" font-size="%d" fill="%s" text-anchor="%s" font-weight="%s">%s</text>'
            % (x, y, size, fill, anchor, weight, html.escape(s)))


def svg(w, h, title, subtitle, body):
    return ('<svg xmlns="http://www.w3.org/2000/svg" width="%d" height="%d" viewBox="0 0 %d %d" '
            'font-family="Segoe UI, Arial, sans-serif"><rect width="100%%" height="100%%" fill="#ffffff"/>%s</svg>'
            % (w, h, w, h, text(24, 32, title, 17, INK, "start", "600") + text(24, 53, subtitle, 13, MUTED) + "".join(body)))


def bars(title, subtitle, items, fmt):
    w, left, top, step, thick = 720, 200, 78, 40, 22
    span = w - left - 90
    biggest = max(v for _, v in items) or 1
    out = []
    for i, (name, v) in enumerate(items):
        y, n = top + i * step, max(span * v / biggest, 1)
        r = min(4, n)
        out.append(text(left - 12, y + 16, name, 13, INK, "end"))
        out.append('<path d="M%d %d h%.1f q%.1f 0 %.1f %.1f v%.1f q0 %.1f -%.1f %.1f h-%.1f z" fill="%s"/>'
                   % (left, y, n - r, r, r, r, thick - 2 * r, r, r, r, n - r, BLUE))
        out.append(text(left + n + 8, y + 16, fmt(v)))
    h = top + len(items) * step + 12
    out.append('<line x1="%d" x2="%d" y1="%d" y2="%d" stroke="%s"/>' % (left, left, top - 8, h - 20, GRID))
    return svg(w, h, title, subtitle, out)


def speedup_line(points):
    w, h, l, r, t, b = 720, 400, 64, 150, 84, 340
    n = max(p[0] for p in points)
    top = max(n, max(p[1] for p in points))
    X = lambda v: l + (w - l - r) * (v - 1) / max(n - 1, 1)
    Y = lambda v: b - (b - t) * v / top
    out = []
    for k in range(0, int(top) + 1):
        out.append('<line x1="%d" x2="%d" y1="%.1f" y2="%.1f" stroke="%s"/>' % (l, w - r, Y(k), Y(k), GRID))
        out.append(text(l - 10, Y(k) + 4, "%dx" % k, 12, MUTED, "end"))
    for k in range(1, n + 1):
        out.append(text(X(k), b + 22, str(k), 12, MUTED, "middle"))
    out.append(text((l + w - r) / 2, b + 46, "Number of workers", 13, MUTED, "middle"))
    out.append('<line x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f" stroke="%s" stroke-width="1.5" stroke-dasharray="6 4"/>'
               % (X(1), Y(1), X(n), Y(n), MUTED))
    path = " ".join("%.1f,%.1f" % (X(a), Y(v)) for a, v in points)
    out.append('<polyline points="%s" fill="none" stroke="%s" stroke-width="2" stroke-linejoin="round"/>' % (path, BLUE))
    for a, v in points:
        out.append('<circle cx="%.1f" cy="%.1f" r="5" fill="%s" stroke="#ffffff" stroke-width="2"/>' % (X(a), Y(v), BLUE))
    end_y, ideal_y = Y(points[-1][1]), Y(n)
    if abs(end_y - ideal_y) < 18:
        end_y = ideal_y + (18 if end_y >= ideal_y else -18)
    out.append(text(X(n) + 12, ideal_y + 4, "Ideal %dx" % n, 13, MUTED))
    out.append(text(X(points[-1][0]) + 12, end_y + 4, "Measured %.2fx" % points[-1][1]))
    return svg(w, h, "Speedup against one Hadoop worker", "Average time with 1 worker / average time with N workers", out)


def write_chart(folder, name, content):
    path = folder / (name + ".svg")
    path.write_text(content, encoding="utf-8")
    edge = next((p for p in (os.path.expandvars(r"%ProgramFiles(x86)%\Microsoft\Edge\Application\msedge.exe"),
                             os.path.expandvars(r"%ProgramFiles%\Microsoft\Edge\Application\msedge.exe")) if os.path.exists(p)), None)
    w, h = re.search(r'width="(\d+)" height="(\d+)"', content).groups()
    if edge:                                # PNG copy for Word; the SVG is enough without Edge
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as profile:
            page = Path(profile, "chart.html")
            page.write_text('<meta charset="utf-8"><body style="margin:0">' + content, encoding="utf-8")
            try:
                subprocess.run([edge, "--headless", "--disable-gpu", "--hide-scrollbars", "--force-device-scale-factor=2",
                                "--user-data-dir=" + os.path.join(profile, "p"), "--window-size=%s,%s" % (w, h),
                                "--screenshot=" + str(folder / (name + ".png")), page.as_uri()],
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=60)
            except subprocess.TimeoutExpired:
                print("Edge was too slow, so only the SVG of %s was saved." % name)
    print("Saved", path)


def report(args):
    raw = args.results / "raw_runs.csv"
    if not raw.exists():
        sys.exit("No measurements yet.")
    rows = summarise(raw)
    if not rows:
        sys.exit("No configuration has correct outputs yet.")
    with (args.results / "performance_summary.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, list(rows[0]))
        w.writeheader()
        w.writerows({k: ("%.6f" % v if isinstance(v, float) else v) for k, v in r.items()} for r in rows)
    num = lambda v, s: s % v if v != "" else "-"
    lines = ["| Configuration | Runs | Average (s) | Median (s) | Min-max (s) | Std dev (s) | Speedup vs sequential | Efficiency vs sequential | Speedup vs 1 worker | Efficiency vs 1 worker |",
             "|---|---|---|---|---|---|---|---|---|---|"]
    pct = lambda v: "%.2f%%" % (100 * v) if v != "" else "-"
    for r in rows:
        lines.append("| %s | %d | %.4f | %.4f | %.4f-%.4f | %.4f | %s | %s | %s | %s |" % (
            label(r), r["runs"], r["mean_s"], r["median_s"], r["min_s"], r["max_s"], r["stdev_s"],
            num(r["speedup_vs_sequential"], "%.4f"), pct(r["efficiency_vs_sequential"]),
            num(r["speedup_vs_1_worker"], "%.4f"), pct(r["efficiency_vs_1_worker"])))
    keys = {(r["environment"], r["config"]) for r in rows}
    missing = [m for k, m in ((("container", "sequential"), "sequential in the container"),
                              (("container", "hadoop"), "Hadoop with 1 or more workers")) if k not in keys]
    if missing:
        lines += ["", "**Not measured yet:** " + "; ".join(missing) + "."]
    (args.results / "performance_summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))
    main = [r for r in rows if r["environment"] == "container"]
    if len(main) > 1:
        order = sorted(main, key=lambda r: (("sequential", "hadoop-local", "hadoop").index(r["config"]), r["workers"]))
        counts = sorted({r["runs"] for r in main})
        write_chart(args.results, "execution_time", bars(
            "Average execution time", "Seconds, average of %s runs (lower is better)" % "-".join(map(str, counts)),
            [(label(r), r["mean_s"]) for r in order], lambda v: "%.2f s" % v if v >= 1 else "%.3f s" % v))
    scaled = sorted((r for r in rows if r["speedup_vs_1_worker"] != ""), key=lambda r: r["workers"])
    if len(scaled) > 1:
        write_chart(args.results, "speedup", speedup_line([(r["workers"], r["speedup_vs_1_worker"]) for r in scaled]))
        write_chart(args.results, "efficiency", bars(
            "Parallel efficiency", "Speedup against one worker / number of workers",
            [(label(r), 100 * r["efficiency_vs_1_worker"]) for r in scaled], lambda v: "%.0f%%" % v))


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="command", required=True)
    for name, func in (("sequential", sequential), ("hadoop", hadoop), ("full", full), ("report", report)):
        s = sub.add_parser(name)
        s.set_defaults(func=func, container=None)
        s.add_argument("--results", type=Path, default=BASE / "results")
        if name != "report":
            s.add_argument("--runs", type=int, default=5)
        if name in ("sequential", "hadoop"):
            s.add_argument("--container", required=name == "hadoop", help="container name from 'docker ps'")
        if name == "hadoop":
            s.add_argument("--workers", type=int, required=True, help="running YARN workers; 0 = single container, no YARN")
        if name == "full":
            s.add_argument("--workers", type=int, nargs="+", default=[1, 2, 3])
            s.add_argument("--compose", type=Path, default=BASE / "docker", help="folder with docker-compose.yaml")
        if name in ("hadoop", "full"):
            s.add_argument("--partitions", type=int, default=4, help="input splits = map tasks; keep it the same for every worker count")
            s.add_argument("--hadoop", default="/opt/hadoop/bin/hadoop")
    args = p.parse_args()
    if getattr(args, "runs", 1) < 1 or getattr(args, "partitions", 1) < 1:
        p.error("--runs and --partitions must be at least 1")
    args.batch = datetime.datetime.now().isoformat(timespec="seconds")
    args.func(args)


if __name__ == "__main__":
    main()
