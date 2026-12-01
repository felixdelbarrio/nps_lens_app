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

      <div className="table-scroll">
        <table className="data-table" data-testid="uploads-table">
          <thead>
            <tr>
              <th>Fichero</th>
              <th>Estado</th>
              <th>Insertados</th>
              <th>Actualizados</th>
              <th>Duplicados</th>
              <th>Timestamp</th>
              <th />
            </tr>
          </thead>
          <tbody>
            {visibleUploads.map((upload) => {
              const duplicateCount =
                upload.duplicate_in_file_rows + upload.duplicate_historical_rows;
              return (
                <tr
                  className={upload.upload_id === activeUploadId ? "is-active" : ""}
                  key={upload.upload_id}
                >
                  <td>
                    <strong>{toBusinessCopy(upload.filename)}</strong>
                    <span>{upload.service_origin_n1}</span>
                  </td>
                  <td>{upload.status}</td>
                  <td>{formatNumber(upload.inserted_rows, { fallback: "0" })}</td>
                  <td>{formatNumber(upload.updated_rows, { fallback: "0" })}</td>
                  <td>{formatNumber(duplicateCount, { fallback: "0" })}</td>
                  <td>{new Date(upload.uploaded_at).toLocaleString("es-ES")}</td>
                  <td>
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
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </section>
  );
}
