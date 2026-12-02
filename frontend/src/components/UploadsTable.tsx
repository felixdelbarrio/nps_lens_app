import { TableCell, TableFrame, type TableColumn } from "./TableFrame";
import { useDeferredValue } from "react";

import type { UploadResult } from "../api";
import { toBusinessCopy } from "../utils/businessCopy";
import { formatNumber } from "../utils/numberFormat";

type UploadsTableProps = {
  uploads: UploadResult[];
  filter: string;
  onFilterChange: (value: string) => void;
  activeUploadId: string | null;
  onSelectUpload: (uploadId: string) => void;
  onDeleteUpload?: (upload: UploadResult) => void;
};

const UPLOAD_COLUMNS: readonly TableColumn[] = [["Fichero", "category"], ["Estado", "text"], ["Insertados", "metric"], ["Actualizados", "metric"], ["Duplicados", "metric"], ["Timestamp", "date"], ["Acciones", "action"]];

export function UploadsTable({
  uploads,
  filter,
  onFilterChange,
  activeUploadId,
  onSelectUpload,
  onDeleteUpload
}: UploadsTableProps) {
  const deferredFilter = useDeferredValue(filter);
  const normalizedFilter = deferredFilter.trim().toLowerCase();
  const visibleUploads = uploads.filter((upload) => {
    if (!normalizedFilter) {
      return true;
    }
    return [upload.filename, upload.status, upload.service_origin, upload.service_origin_n1]
      .join(" ")
      .toLowerCase()
      .includes(normalizedFilter);
  });

  return (
    <section className="panel">
      <div className="panel-heading panel-heading-inline">
        <div>
          <p className="eyebrow">Trazabilidad</p>
          <h2>Histórico de cargas</h2>
        </div>
        <input
          className="history-filter"
          data-testid="history-filter-input"
          onChange={(event) => onFilterChange(event.target.value)}
          placeholder="Filtrar histórico"
          value={filter}
        />
      </div>

      <TableFrame columns={UPLOAD_COLUMNS} label="Histórico de cargas" testId="uploads-table">
          <tbody role="rowgroup">
            {visibleUploads.map((upload) => {
              const duplicateCount =
                upload.duplicate_in_file_rows + upload.duplicate_historical_rows;
              return (
                <tr role="row"
                  className={upload.upload_id === activeUploadId ? "is-active" : ""}
                  key={upload.upload_id}
                >
                  <TableCell column={UPLOAD_COLUMNS[0]}>
                    <strong>{toBusinessCopy(upload.filename)}</strong>
                    <span>{upload.service_origin_n1}</span>
                  </TableCell>
                  <TableCell column={UPLOAD_COLUMNS[1]}>{upload.status}</TableCell>
                  <TableCell column={UPLOAD_COLUMNS[2]}>{formatNumber(upload.inserted_rows, { fallback: "0" })}</TableCell>
                  <TableCell column={UPLOAD_COLUMNS[3]}>{formatNumber(upload.updated_rows, { fallback: "0" })}</TableCell>
                  <TableCell column={UPLOAD_COLUMNS[4]}>{formatNumber(duplicateCount, { fallback: "0" })}</TableCell>
                  <TableCell column={UPLOAD_COLUMNS[5]}>{new Date(upload.uploaded_at).toLocaleString("es-ES")}</TableCell>
                  <TableCell column={UPLOAD_COLUMNS[6]}>
                    <button
                      className="button secondary"
                      data-testid={`show-issues-${upload.upload_id}`}
                      onClick={() => onSelectUpload(upload.upload_id)}
                      type="button"
                    >
                      Ver issues
                    </button>
                    {onDeleteUpload ? (
                      <button
                        className="button secondary button danger"
                        onClick={() => onDeleteUpload(upload)}
                        type="button"
                      >
                        Borrar ingesta
                      </button>
                    ) : null}
                  </TableCell>
                </tr>
              );
            })}
          </tbody>
      </TableFrame>
    </section>
  );
}
