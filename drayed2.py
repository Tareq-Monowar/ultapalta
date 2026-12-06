import threading
import time

TEXT = """distributed systems are fun
map reduce is a programming model
dryad generalizes map reduce into a dag
fun fun fun distributed computing"""

# Each vertex is just an ordinary Python function. "channels" are
# simply Python function arguments/return values here -- in real
# Dryad these would be TCP connections or shared-memory buffers
# between machines (slide 4).
def vertex_read(_inputs):
    print("[VERTEX read]  loading input as a table of lines")
    return TEXT.strip().split("\n")

def vertex_split(inputs):
    lines = inputs["read"]
    print("[VERTEX split] splitting every line into words")
    words = []
    for line in lines:
        words.extend(line.split())
    return words

def vertex_group(inputs):
    words = inputs["split"]
    print("[VERTEX group] grouping words into buckets by value")
    groups = {}
    for w in words:
        groups.setdefault(w, []).append(w)
    return groups

def vertex_count(inputs):
    groups = inputs["group"]
    print("[VERTEX count] counting how many words fall in each bucket")
    return {word: len(bucket) for word, bucket in groups.items()}

def vertex_sort(inputs):
    counts = inputs["count"]
    print("[VERTEX sort]  sorting counts highest to lowest")
    return sorted(counts.items(), key=lambda kv: -kv[1])


def vertex_word_lengths(inputs):
    words = inputs["split"]
    print("[VERTEX word_lengths] computing average word length (parallel branch)")
    time.sleep(0.2)  # simulate real work so the overlap is visible
    return sum(len(w) for w in words) / len(words)

# The DAG itself: for each vertex, list which vertices must finish
# first (its upstream dependencies / incoming channels).
DAG = {
    "read":  {"deps": [],        "fn": vertex_read},
    "split": {"deps": ["read"],  "fn": vertex_split},
    "group": {"deps": ["split"], "fn": vertex_group},
    "count": {"deps": ["group"], "fn": vertex_count},
    "sort":  {"deps": ["count"], "fn": vertex_sort},
}

# JOB MANAGER: the slide-4 "Job Manager (builds & schedules the DAG)".
# Runs each vertex in its own thread as soon as its dependencies are
# all done. With this particular DAG every vertex depends on exactly
# one other, so it runs like a pipeline -- but this scheduler works
# for ANY DAG shape, including vertices that could run side by side.
def run_dag(dag):
    results = {}
    lock = threading.Lock()
    threads = {}

    def worker(name, node):
        # Wait for every dependency (upstream channel) to deliver data
        for dep in node["deps"]:
            threads[dep].join()
        with lock:
            inputs = {dep: results[dep] for dep in node["deps"]}
        start = time.time()
        results[name] = node["fn"](inputs)
        print(f"[JOB MANAGER] vertex '{name}' finished in "
              f"{time.time() - start:.3f}s")

    for name, node in dag.items():
        t = threading.Thread(target=worker, args=(name, node))
        threads[name] = t

    print("[JOB MANAGER] starting all vertices "
          "(each waits for its own dependencies)")
    for t in threads.values():
        t.start()
    for t in threads.values():
        t.join()

    return results

def main():
    results = run_dag(DAG)
    print("\n[JOB MANAGER] FINAL OUTPUT (top word counts):")
    for word, count in results["sort"][:5]:
        print(f"  {word:12s} {count}")
    print(f"\n[JOB MANAGER] average word length: {results['word_lengths']:.2f}")
    
if __name__ == "__main__":
    main()