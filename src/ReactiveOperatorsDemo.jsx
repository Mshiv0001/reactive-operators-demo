import React, { useEffect, useState } from "react";
import { of, from, interval, merge, zip, concat } from "rxjs";
import { map, filter, mergeMap, reduce, take, delay } from "rxjs/operators";

export default function ReactiveOperatorsDemo() {
  const [logs, setLogs] = useState([]);

  const addLog = (msg) => setLogs((prev) => [...prev, msg]);

  useEffect(() => {
    setLogs([]);

    function title(name) {
      addLog(`\n==== ${name.toUpperCase()} ====`);
    }

    // 1️⃣ map
    title("map");
    of("mohit", "shivhare", "rxjs")
      .pipe(
        map((s) => s.toUpperCase()),
        map((s) => `${s} (${s.length})`)
      )
      .subscribe((v) => addLog(`map -> ${v}`));

    // 2️⃣ filter
    title("filter");
    from([1, 2, 3, 4, 5, 6, 7, 8, 9, 10])
      .pipe(filter((x) => x % 2 === 0))
      .subscribe((v) => addLog(`filter -> ${v}`));

    // 3️⃣ flatMap (mergeMap)
    title("flatMap (mergeMap)");
    of("a", "bb", "ccc")
      .pipe(
        mergeMap((w) =>
          of(`len("${w}")=${w.length}`).pipe(delay(300 - w.length * 100))
        )
      )
      .subscribe((v) => addLog(`flatMap -> ${v}`));

    // 4️⃣ reduce
    title("reduce");
    from([3, 5, 7, 9])
      .pipe(reduce((acc, curr) => acc + curr, 0))
      .subscribe((sum) => addLog(`reduce (sum) -> ${sum}`));

    from(["Re", "ac", "tor"])
      .pipe(reduce((acc, curr) => acc + curr, ""))
      .subscribe((res) => addLog(`reduce (concat) -> ${res}`));

    // 5️⃣ merge
    title("merge");
    const fast$ = interval(100).pipe(take(3), map((i) => "A" + (i + 1)));
    const slow$ = interval(150).pipe(take(3), map((i) => "B" + (i + 1)));
    merge(fast$, slow$).subscribe((v) => addLog(`merge -> ${v}`));

    // 6️⃣ zip
    title("zip");
    const colors$ = from(["Red", "Green", "Blue"]);
    const codes$ = from([1, 2, 3]);
    zip(colors$, codes$)
      .pipe(map(([c, code]) => `${c}-${code}`))
      .subscribe((v) => addLog(`zip -> ${v}`));

    // 7️⃣ concat
    title("concat");
    const first$ = from(["X1", "X2"]);
    const second$ = from(["Y1", "Y2"]);
    concat(first$, second$).subscribe((v) => addLog(`concat -> ${v}`));
  }, []);

  return (
    <div style={{ padding: "20px", fontFamily: "monospace" }}>
      <h2>⚡ Reactive Streams Operators Demo (RxJS + React)</h2>
      <pre>
        {logs.map((line, i) => (
          <div key={i}>{line}</div>
        ))}
      </pre>
    </div>
  );
}
