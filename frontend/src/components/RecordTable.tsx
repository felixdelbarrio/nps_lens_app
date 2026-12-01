import { EvidenceText } from "./EvidenceText";
import { formatDisplayValue } from "../utils/numberFormat";

type RecordTableProps = {
  rows: Array<Record<string, unknown>>;
  emptyMessage: string;
  testId?: string;
  columns?: string[];
};

export function RecordTable({ rows, emptyMessage, testId, columns: providedColumns }: RecordTableProps) {
  if (!rows.length) {
    return <p className="empty-state">{emptyMessage}</p>;
  }

  const columns = (providedColumns?.length ? providedColumns : Object.keys(rows[0] || {})).filter(
    (column) => !column.endsWith("__href") && !column.endsWith("__hyperlink") && !column.endsWith("__segments")
  );

  function renderCell(row: Record<string, unknown>, column: string, rowIndex: number) {
    const hrefCandidate = row[`${column}__href`] ?? row[`${column}__hyperlink`];
    const href = typeof hrefCandidate === "string" ? hrefCandidate.trim() : "";
    const label = formatDisplayValue(row[column], column);
    if (!href || !label) {
      return <EvidenceText text={label} segments={row[`${column}__segments`]} />;
    }
    return (
      <a
        className="table-link"
        href={href}
        key={`${rowIndex}-${column}-link`}
        rel="noreferrer"
        target="_blank"
      >
        {label}
      </a>
    );
  }

  return (
    <div className="table-scroll record-table-shell">
      <table className="data-table record-table" role="table" data-testid={testId}>
        <thead role="rowgroup">
          <tr role="row">
            {columns.map((column) => (
              <th scope="col" role="columnheader" key={column}>{column}</th>
            ))}
          </tr>
        </thead>
        <tbody role="rowgroup">
          {rows.map((row, rowIndex) => (
            <tr role="row" key={`record-row-${rowIndex}`}>
              {columns.map((column) => (
                <td role="cell" key={`${rowIndex}-${column}`}><span className="record-label" aria-hidden="true">{column}</span>{renderCell(row, column, rowIndex)}</td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
