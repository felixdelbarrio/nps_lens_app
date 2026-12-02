import { recordTableKinds } from "../design/tables.js";
import { TableCell, TableFrame, type TableColumn } from "./TableFrame";
import { EvidenceText } from "./EvidenceText";
import { formatDisplayValue } from "../utils/numberFormat";

type RecordTableProps = {
  rows: Array<Record<string, unknown>>;
  emptyMessage: string;
  testId?: string;
  columns?: string[];
  cards?: boolean;
  label?: string;
};

export function RecordTable({ rows, emptyMessage, testId, columns: providedColumns, cards = true, label = "Tabla de resultados" }: RecordTableProps) {
  if (!rows.length) {
    return <p className="empty-state">{emptyMessage}</p>;
  }

  const columns = (providedColumns?.length ? providedColumns : Object.keys(rows[0] || {})).filter(
    (column) => !column.endsWith("__href") && !column.endsWith("__hyperlink") && !column.endsWith("__segments")
  );

  const kinds = recordTableKinds(columns, rows);
  const tableColumns: TableColumn[] = columns.map((column, index) => [column, kinds[index]]);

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
    <TableFrame columns={tableColumns} label={label} cards={cards} testId={testId}>
      <tbody role="rowgroup">
        {rows.map((row, rowIndex) => (
          <tr role="row" key={`record-row-${rowIndex}`}>
            {columns.map((column, index) => (
              <TableCell column={tableColumns[index]} cards={cards} key={`${rowIndex}-${column}`}>{renderCell(row, column, rowIndex)}</TableCell>
            ))}
          </tr>
        ))}
      </tbody>
    </TableFrame>
  );
}
