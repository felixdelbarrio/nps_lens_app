import { TableCell, TableFrame, type TableColumn } from "./TableFrame";
import type { HelixUploadHistoryItem } from "../api";
import { toBusinessCopy } from "../utils/businessCopy";
import { formatNumber } from "../utils/numberFormat";

type HelixUploadsTableProps = {
  uploads: HelixUploadHistoryItem[];
  onDeleteUpload: (upload: HelixUploadHistoryItem) => void;
};

const HELIX_UPLOAD_COLUMNS: readonly TableColumn[] = [["Fichero", "category"], ["Filas", "metric"], ["Timestamp", "date"], ["Acciones", "action"]];

export function HelixUploadsTable({ uploads, onDeleteUpload }: HelixUploadsTableProps) {
  return (
    <section className="panel">
      <div className="panel-heading">
        <div>
          <p className="eyebrow">Incidencias</p>
          <h2>Histórico de ingestas</h2>
        </div>
      </div>
      <TableFrame columns={HELIX_UPLOAD_COLUMNS} label="Histórico de ingestas Helix">
          <tbody role="rowgroup">
            {uploads.map((upload) => (
              <tr role="row" key={upload.upload_id}>
                <TableCell column={HELIX_UPLOAD_COLUMNS[0]}><strong>{toBusinessCopy(upload.filename)}</strong></TableCell>
                <TableCell column={HELIX_UPLOAD_COLUMNS[1]}>{formatNumber(upload.row_count, { fallback: "0" })}</TableCell>
                <TableCell column={HELIX_UPLOAD_COLUMNS[2]}>{new Date(upload.uploaded_at).toLocaleString("es-ES")}</TableCell>
                <TableCell column={HELIX_UPLOAD_COLUMNS[3]}>
                  <button
                    className="button secondary button danger"
                    onClick={() => onDeleteUpload(upload)}
                    type="button"
                  >
                    Borrar ingesta
                  </button>
                </TableCell>
              </tr>
            ))}
          </tbody>
      </TableFrame>
        
    </section>
  );
}
