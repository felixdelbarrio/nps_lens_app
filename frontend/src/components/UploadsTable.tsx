import { TableCell, TableFrame, type TableColumn } from "./TableFrame";
import { useDeferredValue } from "react";

import type { UploadResult } from "../api";
import { toBusinessCopy } from "../utils/businessCopy";
import { formatNumber } from "../utils/numberFormat";

type UploadsTableProps = {
  uploads: UploadResult[];
  filter: string;
  filterPlaceholder?: string;
  onFilterChange: (value: string) => void;
  activeUploadId: string | null;
  onSelectUpload?: (uploadId: string) => void;
  disabled?: boolean;
  onDeleteUpload?: (upload: UploadResult) => void;
};

const UPLOAD_COLUMNS: readonly TableColumn[] = [["Fichero", "category"], ["Estado", "text"], ["Insertados", "metric"], ["Actualizados", "metric"], ["Duplicados", "metric"], ["Timestamp", "date"], ["Acciones", "action"]];

export function UploadsTable({
  uploads,
  filter,
  filterPlaceholder = "Filtrar histórico",
  onFilterChange,
  activeUploadId,
  onSelectUpload,
  onDeleteUpload,
  disabled = false
}: UploadsTableProps) {
  const deferredFilter = useDeferredValue(filter);
  const normalizedFilter = deferredFilter.trim().toLowerCase();
  const visibleUploads = uploads.filter((upload) => {
    if (!normalizedFilter) {
      return true;
    }
    return [upload.filename, upload.status, upload.service_origin, upload.service_origin_n1, upload.load_channel, upload.load_channel === "App" ? "Móvil" : "", upload.uploaded_at, new Date(upload.uploaded_at).toLocaleString("es-ES")]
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
          placeholder={filterPlaceholder}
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
                    <span>{upload.survey_type === "termico" ? "Térmico · Fichero completo" : upload.survey_type === "canal" ? `Canal · ${upload.load_channel === "App" ? "Móvil" : upload.load_channel === "Web" ? "Web" : upload.load_channel === "Todos" ? "Mixta" : "Sin canal acreditado"}${upload.channel_inferred ? " (histórica)" : ""}` : upload.service_origin_n1}</span>
                    {upload.sheet_name ? <span>{upload.sheet_name}</span> : null}
                  </TableCell>
                  <TableCell column={UPLOAD_COLUMNS[1]}>{upload.status}</TableCell>
                  <TableCell column={UPLOAD_COLUMNS[2]}>{formatNumber(upload.inserted_rows, { fallback: "0" })}</TableCell>
                  <TableCell column={UPLOAD_COLUMNS[3]}>{formatNumber(upload.updated_rows, { fallback: "0" })}</TableCell>
                  <TableCell column={UPLOAD_COLUMNS[4]}>{formatNumber(duplicateCount, { fallback: "0" })}</TableCell>
                  <TableCell column={UPLOAD_COLUMNS[5]}>{new Date(upload.uploaded_at).toLocaleString("es-ES")}</TableCell>
                  <TableCell column={UPLOAD_COLUMNS[6]}>
                    {onSelectUpload ? <button
                      disabled={disabled}
                      className="button secondary"
                      data-testid={`show-issues-${upload.upload_id}`}
                      onClick={() => onSelectUpload(upload.upload_id)}
                      type="button"
                    >
                      Ver issues
                    </button> : null}
                    {onDeleteUpload ? (
                      <button
                        disabled={disabled || upload.status === "processing"}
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
