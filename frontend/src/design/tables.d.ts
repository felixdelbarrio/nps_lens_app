export type TableColumnKind = "metric" | "identifier" | "date" | "category" | "text" | "narrative" | "field" | "action";
export function tableColumnKind(label: string, samples?: unknown[], key?: string): TableColumnKind;
export function recordTableKinds(columns: string[], rows: Array<Record<string, unknown>>, labels?: Record<string, string>): TableColumnKind[];
export function tableLayout(kinds: TableColumnKind[]): {
  minWidth: string;
  columns: Array<{ kind: TableColumnKind; flexible: boolean }>;
};
