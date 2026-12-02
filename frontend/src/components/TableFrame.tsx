import type { CSSProperties, ReactNode } from "react";
import { tableLayout, type TableColumnKind } from "../design/tables.js";

export type TableColumn = readonly [label: string, kind: TableColumnKind];

type TableFrameProps = {
  columns: readonly TableColumn[];
  children: ReactNode;
  label: string;
  cards?: boolean;
  className?: string;
  shellClassName?: string;
  testId?: string;
};

/** A single scroll/card shell for data and interactive administrative tables. */
export function TableFrame({ columns, children, label, cards = true, className = "", shellClassName = "", testId }: TableFrameProps) {
  const layout = tableLayout(columns.map(([, kind]) => kind));
  return (
    <div className={`table-scroll ${cards ? "record-table-shell" : "matrix-table-shell"} ${shellClassName}`.trim()} role="region" aria-label={label} tabIndex={0}>
      <table className={`data-table semantic-table ${cards ? "record-table" : "matrix-table"} ${className}`.trim()} role="table" data-testid={testId} style={{ "--table-min-width": layout.minWidth } as CSSProperties}>
        <colgroup>{layout.columns.map(({ kind, flexible }, index) => <col key={index} data-column-kind={kind} data-flexible={flexible ? "true" : undefined} />)}</colgroup>
        <thead role="rowgroup"><tr role="row">{columns.map(([heading, kind], index) => <th key={index} scope="col" role="columnheader" data-column-kind={kind}>{heading}</th>)}</tr></thead>
        {children}
      </table>
    </div>
  );
}

export function TableCell({ column, children, cards = true, className }: { column: TableColumn; children: ReactNode; cards?: boolean; className?: string }) {
  const [label, kind] = column;
  return <td role="cell" data-column-kind={kind} className={className}>{cards ? <span className="record-label" aria-hidden="true">{label}</span> : null}{children}</td>;
}
