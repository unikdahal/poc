const paths = {
  queries: "M4 5h16M4 12h9M4 19h7 M16 15l5 4-5 4",
  engines: "M3 4h18v6H3zM3 14h18v6H3zM7 7h1m-1 10h1",
  tables: "M3 4h18v16H3zM3 9h18M3 14h18M10 9v11",
  pipelines: "M3 3h6v6H3zM15 15h6v6h-6zM6 9v6a3 3 0 0 0 3 3h6M15 6h3v3",
  compare: "M7 5h14l-4-4m4 4-4 4M17 18H3l4-4m-4 4 4 4",
  sql: "M3 4h18v16H3zM7 9l3 3-3 3m6 0h4",
  search: "M17 10a7 7 0 1 1-14 0 7 7 0 0 1 14 0ZM15 15l6 6",
  panel: "M3 4h18v16H3zM9 4v16",
  keys: "M2 5h20v14H2zM6 9h.1m4 0h.1m4 0h.1m4 0h.1M6 12h.1m4 0h.1m4 0h.1m4 0h.1M8 15h8",
  refresh: "M20 5v6h-6M4 19v-6h6M20 11a8 8 0 0 0-14-4M4 13a8 8 0 0 0 14 4",
  download: "M12 3v12m-5-5 5 5 5-5M4 15v5h16v-5",
  arrow: "M5 12h14m-6-6 6 6-6 6",
  check: "M5 12l5 5 9-10",
  failed: "M6 6l12 12M6 18 18 6",
  running: "M12 3a9 9 0 1 1-9 9M12 7v5l3 2",
  activity: "M2 12h5l3-8 4 16 3-8h5",
  density: "M4 5h16M4 10h16M4 15h16M4 20h16",
  pause: "M8 5v14M16 5v14",
  play: "M6 4l13 8-13 8z",
};
export type Glyph = keyof typeof paths;

export function Icon({ name, size = 17 }: { name: Glyph; size?: number }) {
  return (
    <svg aria-hidden width={size} height={size} viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.75" strokeLinecap="round" strokeLinejoin="round">
      <path d={paths[name]} />
    </svg>
  );
}
