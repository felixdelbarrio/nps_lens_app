import path from "node:path";
import fs from "node:fs";
import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";

import { expect, test } from "@playwright/test";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

function fixtureExcel(name: string) {
  const fixturesDir = path.resolve(__dirname, "../../tests/fixtures/excel");
  const expected = name.normalize("NFD");
  const match = fs
    .readdirSync(fixturesDir)
    .find((entry) => entry.normalize("NFD") === expected);

  if (!match) {
    throw new Error(`Fixture not found: ${name}`);
  }

  return path.join(fixturesDir, match);
}

const marchFixtureSource = fixtureExcel("NPS Térmico Senda - 03Marzo.xlsx");
const marchFixtureSuffix = /03Marzo\.xlsx/;

// Keep the schema-drift workbook and real multi-ZIP exchange, but bound the
// functional browser scenario independently of the production corpus size.
function prepareMarchFixture(target: string) {
  const script = `
import sys
from openpyxl import load_workbook, Workbook
from nps_lens.services.classification_protocol import canonical_comment_key, COMMENT_CLASSIFICATION_BATCH_ROWS
source, target = sys.argv[1:]
with_source = load_workbook(source, read_only=True, data_only=True)
try:
    sheet = with_source.active
    rows = iter(sheet.values)
    headers = next(rows)
    output = Workbook(write_only=True)
    dest = output.create_sheet(sheet.title)
    dest.append(headers)
    date_index = headers.index("Fecha")
    comment_index = headers.index("Comment")
    id_index = headers.index("ID")
    seen = set()
    texts = set()
    target_count = 3 * COMMENT_CLASSIFICATION_BATCH_ROWS
    for row in rows:
        if not row[date_index] or not str(row[comment_index] or "").strip():
            continue
        identity = row[id_index]
        if identity is None or identity in seen:
            continue
        text_key = canonical_comment_key(str(row[comment_index]))
        if text_key in texts:
            continue
        seen.add(identity)
        texts.add(text_key)
        dest.append(row)
        if len(texts) == target_count:
            break
    assert len(texts) == target_count, "Insufficient distinct canonical comments in March fixture"
    output.save(target)
finally:
    with_source.close()
`;
  fs.mkdirSync(path.dirname(target), { recursive: true });
  execFileSync(path.resolve(__dirname, "../../.venv/bin/python"), ["-c", script, marchFixtureSource, target]);
  return target;
}


function responseZip(input: string, output: string, stage: "designer" | "classifier" | "semantic") {
  const script = `
import json, sys, zipfile
source, target, stage = sys.argv[1:]
with zipfile.ZipFile(source) as archive:
    manifest = json.loads(archive.read("manifest.json"))
    comments = {name: json.loads(archive.read(name)) for name in archive.namelist() if name.startswith("comments/")}
    if stage in ("classifier", "semantic"):
        categories = json.loads(archive.read("taxonomy.json"))["categories"]
    if stage == "classifier":
        assert manifest["schema_version"] == "nps-lens-comments/5"
        categories = json.loads(archive.read("taxonomy.json"))["categories"]
        primary = next(key for key, pair in categories.items() if pair["lever"] == "Atención" and pair["sublever"] == "Resolución")
taxonomy = {"taxonomy": [
    {"lever": "Atención", "sublevers": ["Resolución"]},
    {"lever": "Sin clasificación temática", "sublevers": ["Información insuficiente", "Tema no cubierto"]},
]}
for branch in taxonomy["taxonomy"]:
    branch["sublevers"] = [{"name": sub, "criterion": "Usar solo para el significado explícito de " + sub} for sub in branch["sublevers"]]
with zipfile.ZipFile(target, "w", zipfile.ZIP_DEFLATED) as archive:
    archive.writestr("manifest.json", json.dumps(manifest, ensure_ascii=False))
    if stage == "designer":
        taxonomy["review"] = {"quotes": [row["Comment"] for value in comments.values() for row in value["comments"] if row["Comment"].strip()][:1], "reason": "Fronteras contrastadas con la narrativa del corpus."}
        archive.writestr("taxonomy.json", json.dumps(taxonomy, ensure_ascii=False))
    elif stage == "semantic":
        result = {"criteria": {key: "Usar para " + pair["sublever"] + "; excluir temas distintos." for key, pair in categories.items()}, "review": {"quotes": [row["Comment"] for value in comments.values() for row in value["comments"] if row["Comment"].strip()][:1], "reason": "Fronteras contrastadas con la narrativa del corpus."}}
        archive.writestr("criteria.json", json.dumps(result, ensure_ascii=False))
    else:
        for name, payload in comments.items():
            result = {"classifications": [{"id": row["id"], "primary": primary, "secondary": []} for row in payload["comments"]]}
            archive.writestr(name.replace("comments/", "results/"), json.dumps(result, ensure_ascii=False))
`;
  execFileSync(path.resolve(__dirname, "../../.venv/bin/python"), ["-c", script, input, output, stage]);
}

async function exportedPath(page: import("@playwright/test").Page, title: string) {
  const pattern = /ZIP guardado en (.+?\.zip)/;
  const message = await page.locator("article").filter({has:page.getByRole("heading", {name:title,exact:true})}).last().getByText(pattern).textContent();
  const match = message?.match(pattern);
  if (!match) throw new Error(`No se encontró la ruta del ZIP en: ${message}`);
  return match[1];
}
test("uploads a schema-drift file and shows cumulative results", async ({ page }, testInfo) => {
  test.setTimeout(600000);
  const marchFixture = prepareMarchFixture(testInfo.outputPath(path.basename(marchFixtureSource)));

  // This scenario starts in desktop mode; later it explicitly exercises mobile.
  await page.setViewportSize({ width: 1440, height: 900 });
  const businessCatalog = page.getByRole("combobox", { name: "Catálogo", exact: true });
  const logRecord = page.getByRole("combobox", { name: "Registro", exact: true });
  const classificationFramework = page.getByRole("combobox", {
    name: "Marco de clasificación",
    exact: true
  });
  const selectBusinessCatalog = async (value: string) => {
    await expect(businessCatalog).toBeVisible({ timeout: 30000 });
    await businessCatalog.selectOption(value, { timeout: 30000 });
    await expect(businessCatalog).toHaveValue(value);
  };

  // Use the same filter controls as a user: the native select is hidden by the
  // shared searchable-select controller, so drive its visible button/listbox.
  const selectScopeFilters = async (choices: Array<[string, string]>) => {
    const filters = page.getByTestId("analysis-filters");
    await filters.getByRole("button", { name: "Filtros", exact: true }).click();
    const dialog = page.getByRole("dialog", { name: "Filtros", exact: true });
    for (const [label, value] of choices) {
      await dialog.getByRole("button", { name: new RegExp(`^${label}:`) }).click();
      await page.getByRole("listbox", { name: label, exact: true }).getByRole("option", { name: value, exact: true }).click();
    }
    await dialog.getByRole("button", { name: "Aplicar filtros", exact: true }).click();
    await expect(dialog).toHaveCount(0);
    await expect(page.getByTestId("operational-state")).toHaveText("OPERATIVO", { timeout: 180000 });
  };

  await page.goto("/");
  await expect(
    page.getByRole("heading", {
      name: /EDC NPS Lens/i
    })
  ).toBeVisible();
  await page.getByRole("button", { name: "Administración", exact: true }).click();
  await expect(page.locator(".geography-tabs")).toHaveCount(0);
  await page.getByRole("tab", { name: "Ingesta", exact: true }).click();
  await selectScopeFilters([["Tipo de NPS", "Térmico"]]);
  await expect(page.getByTestId("survey-type-select")).toHaveValue("termico");
  await expect(page.getByTestId("ingest-channel-select")).toHaveValue("Todos");
  await expect(page.getByTestId("upload-input")).toBeVisible();
  await page.getByTestId("upload-input").setInputFiles(marchFixture);
  await page.getByRole("checkbox", { name: /confirmo que todas sus respuestas pertenecen a BBVA México/ }).check();
  const [uploadResponse] = await Promise.all([
    page.waitForResponse(response => new URL(response.url()).pathname === "/api/uploads/nps" && response.request().method() === "POST", { timeout: 180000 }),
    page.getByRole("button", { name: "Importar / actualizar NPS" }).click()
  ]);
  expect(uploadResponse.ok(), await uploadResponse.text()).toBeTruthy();
  const upload = await uploadResponse.json();
  expect(upload).toMatchObject({ status: "completed", service_origin: "BBVA México", survey_type: "termico", survey_channel: "Todos" });
  expect(upload.inserted_rows).toBeGreaterThan(0);
  await expect(page.getByRole("tab", { name: "Logs", selected: true })).toBeVisible({ timeout: 180000 });
  await expect(logRecord).toHaveValue("traceability");
  await expect(page.getByTestId("uploads-table")).toContainText(marchFixtureSuffix, {
    timeout: 180000
  });
  await page.getByTestId("uploads-table").getByRole("row", { name: marchFixtureSuffix }).getByRole("button", { name: "Ver issues", exact: true }).click();
  await expect(page.getByTestId("selected-upload-name")).toContainText(marchFixtureSuffix);
  await expect(page.getByTestId("selected-issues-list")).toContainText("extra_columns_detected");

  await page.getByRole("tab", { name: "Configuración de negocio", exact: true }).click();
  await selectBusinessCatalog("advanced");
  const [reprocessed] = await Promise.all([
    page.waitForResponse(response => response.url().includes("/api/reprocess") && response.request().method() === "POST"),
    page.getByTestId("reprocess-button").click(),
  ]);
  expect(reprocessed.ok()).toBeTruthy();
  await expect(page.getByTestId("reprocess-button")).toHaveText("Reprocesar agregados", {timeout: 15000});

  await page.getByRole("tab", { name: "Datos" }).click();
  await expect(page.getByTestId("data-table")).toContainText("Browser");
  await expect(page.getByTestId("error-banner")).toHaveCount(0);

  await page.getByRole("tab", { name: "Taxonomy Studio", exact: true }).click();
  await expect(page.getByTestId("survey-type-select")).toHaveValue("termico");
  await expect(classificationFramework).toHaveValue("SOURCE");
  await expect(page.getByText("Normalización · tabla de equivalencias")).toHaveCount(0);
  const semantic = page.locator("article").filter({has:page.getByRole("heading", {name:"Crear similitud semántica",exact:true})});
  await expect(semantic).toBeVisible();
  await expect(semantic.getByLabel("URL · Crear similitud semántica")).toHaveValue("https://chatgpt.com/g/g-p-6ac743802efc81a4a705074f9fd2644b");
  await semantic.getByRole("button", {name:"Exportar comentarios y taxonomía para crear criterios"}).click();
  const semanticInput = await exportedPath(page, "Crear similitud semántica");
  const semanticOutput = path.join(path.dirname(semanticInput), "semantic-response.zip");
  responseZip(semanticInput, semanticOutput, "semantic");
  const [semanticImport] = await Promise.all([
    page.waitForResponse(response => response.url().includes("/discovery/semantic/import")),
    semantic.getByLabel("Importar ZIP de criterios semánticos").setInputFiles(semanticOutput),
  ]);
  expect(semanticImport.ok(), await semanticImport.text()).toBeTruthy();
  await expect(semantic.getByText(/Criterios semánticos importados/)).toBeVisible();
  await expect(semantic.getByText("0 pendientes")).toBeVisible();

  const originalTaxonomy = page.locator("article").filter({
    has: page.getByRole("heading", { name: "Taxonomía Original", exact: true })
  });
  await originalTaxonomy.getByText("Explorar Taxonomía Original", {exact:true}).click();
  await expect(originalTaxonomy.locator(".taxonomy-table")).toBeVisible();
  await page.screenshot({path:"test-results/taxonomy-original.png",fullPage:true});
  const originalDownload = page.waitForEvent("download");
  await originalTaxonomy.getByRole("link", {name:"Descargar taxonomía en Excel", exact:true}).click();
  expect((await originalDownload).suggestedFilename()).toBe("taxonomia-source.xlsx");

  await page.getByRole("tab",{name:"Análisis con LLM"}).click();
  await expect(page.getByRole("heading", {name:"Clasifica incidencias",exact:true})).toBeVisible();
  await expect(page.getByRole("heading", {name:"Vincula Helix ↔ VoC",exact:true})).toBeVisible();
  await expect(page.getByRole("switch", {name:"Vinculación con LLM"})).toHaveCount(0);
  await expect(page.getByLabel("Importar ZIP de vínculos", {exact:true})).toBeVisible();
  await expect(page.getByRole("button", { name: "Usar como lente" })).toHaveCount(0);
  await page.getByRole("button", { name: "Exportar comentarios para crear taxonomía" }).click();
  const designerInput = await exportedPath(page, "Crear Taxonomía");
  const designerOutput = path.join(path.dirname(designerInput), "designer-response.zip");
  responseZip(designerInput, designerOutput, "designer");
  await page.getByLabel("Importar ZIP de taxonomía", {exact:true}).setInputFiles(designerOutput);
  await expect(page.getByText(/Propuesta de taxonomía importada/)).toBeVisible();
  await expect(page.getByLabel("Importar ZIP de taxonomía", {exact:true})).toBeEnabled({timeout:30000});
  const proposal = page.getByRole("region", {name:"Propuesta DISCOVERED"});
  await expect(proposal.locator("details")).not.toHaveAttribute("open", "");
  await expect(proposal.getByText("Criterio:", {exact:false}).first()).toBeHidden();
  const downloadPromise = page.waitForEvent("download");
  await proposal.getByRole("link", {name:"Descargar taxonomía en Excel"}).click();
  expect((await downloadPromise).suggestedFilename()).toBe("taxonomia-discovered-propuesta.xlsx");
  await proposal.getByText("Ver taxonomía", {exact:true}).click();
  await expect(proposal.getByText("Criterio:", {exact:false}).first()).toBeVisible();
  await page.getByRole("button", { name: "Aceptar taxonomía DISCOVERED" }).click();
  await expect(classificationFramework).toHaveValue("SOURCE");
  await classificationFramework.selectOption("DISCOVERED", { timeout: 30000 });
  await expect(page.getByRole("combobox", { name: "Clasificación de comentarios", exact: true })).toHaveValue("llm", {timeout: 30000});
  await expect(page.getByRole("combobox", { name: "Clasificación de comentarios", exact: true }).locator('option[value="rules"]')).toHaveCount(0);
  await page.getByText("Explorar Descubierta por LLM", {exact:true}).click();
  await expect(page.getByText("Clasifica comentarios con esta taxonomía para ver volumen, NPS y ejemplos.")).toBeVisible();
  await expect(classificationFramework).toHaveValue("DISCOVERED");

  let exportCount = 0;
  let hiddenDashboardRequests = 0;
  const countHiddenDashboard = (request: import("@playwright/test").Request) => {
    if (new URL(request.url()).pathname === "/api/dashboard/nps") hiddenDashboardRequests++;
  };
  page.on("request", countHiddenDashboard);
  page.on("request", request => {
    if (request.url().includes("/discovery/classifier/export") && request.method() === "POST") exportCount++;
  });
  const [classificationExport] = await Promise.all([
    page.waitForResponse(response => response.url().includes("/discovery/classifier/export") && response.request().method() === "POST"),
    page.getByRole("button", { name: "Descargar todos los ZIP de comentarios pendientes" }).click(),
  ]);
  expect(classificationExport.ok(), await classificationExport.text()).toBeTruthy();
  const { saved_paths: classifierInputs } = await classificationExport.json();
  expect(classifierInputs.length).toBeGreaterThan(1);
  await expect(page.getByRole("region", { name: "ZIP preparados" })).toBeVisible();
  const classifierUpload = page.getByLabel("Importar ZIP de comentarios clasificados");
  let previousPending = Infinity;
  for (const classifierInput of classifierInputs) {
    const classifierOutput = classifierInput.replace(/\.zip$/, "-response.zip");
    responseZip(classifierInput, classifierOutput, "classifier");
    await expect(classifierUpload, `Importación del lote ${path.basename(classifierInput)} (${classifierInputs.indexOf(classifierInput) + 1}/${classifierInputs.length})`).toBeEnabled({ timeout: 45000 });
    const [classificationImport] = await Promise.all([
      page.waitForResponse(response => response.url().includes("/discovery/classifier/import") && response.request().method() === "POST"),
      classifierUpload.setInputFiles(classifierOutput),
    ]);
    expect(classificationImport.ok(), await classificationImport.text()).toBeTruthy();
    const { progress } = await classificationImport.json();
    expect(progress.pending).toBeGreaterThanOrEqual(0);
    expect(progress.pending).toBeLessThan(previousPending);
    expect(progress.received + progress.pending).toBe(progress.total);
    previousPending = progress.pending;
    await expect(page.getByText(/Importación validada/)).toBeVisible();
  }
  expect(previousPending).toBe(0);
  expect(exportCount).toBe(1);
  await expect(classifierUpload).toBeEnabled({ timeout: 45000 });
  expect(hiddenDashboardRequests).toBe(0);
  page.off("request", countHiddenDashboard);
  await expect(page.getByRole("button", { name: "Descargar todos los ZIP de comentarios pendientes" })).toBeDisabled();
  await expect(page.getByText("Explorar Descubierta por LLM", {exact:true})).toBeVisible();

  await page.getByText("Comparar taxonomías", {exact:true}).click();
  await page.getByText("Ver comparación", {exact:true}).click();
  await expect(page.locator(".taxonomy-comparison .taxonomy-table")).toBeVisible();
  await page.screenshot({path:"test-results/taxonomy-comparison.png",fullPage:true});
  await classificationFramework.selectOption("DISCOVERED", { timeout: 30000 });
  await expect(classificationFramework).toHaveValue("DISCOVERED");
  await expect(page.getByTestId("error-banner")).toHaveCount(0);
  await page.getByRole("button", {name:"Comentarios", exact: true }).click();
  await expect(page.getByRole("combobox", { name: "Clasificación de comentarios", exact: true })).toHaveCount(0);
  await expect(page.getByLabel("Método de vinculación")).toHaveCount(0);
  await expect(page.getByRole("switch", { name: "Vinculación con LLM", exact: true })).toHaveCount(0);
  await expect(page.getByTestId("error-banner")).toHaveCount(0);
  await page.reload();
  await expect(page.getByTestId("operational-state")).toHaveText("OPERATIVO", { timeout: 180000 });
  await page.getByRole("button", { name: "Evolución NPS", exact: true }).click();
  // Startup intentionally defaults to Canal. Reopen the ingested population
  // and its concrete month explicitly before checking persisted analytics.
  await selectScopeFilters([["Tipo de NPS", "Térmico"]]);
  await selectScopeFilters([["Año", "2026"], ["Mes", "Marzo"]]);
  await expect(page.getByTestId("survey-type-select")).toHaveValue("termico");
  await expect(page.getByTestId("period-month-select")).toHaveValue("03");
  await expect(page.getByRole("heading", {name:"Datos acumulados hasta Marzo 2026",exact:true})).toBeVisible({timeout:180000});
  await expect(page.getByTestId("operational-state")).toHaveText("OPERATIVO", {timeout:180000});
  const evidenceTab = page.getByRole("button", {name:"Evidencia Helix ↔ VoC",exact:true});
  await evidenceTab.click();
  await expect(evidenceTab).toHaveAttribute("aria-current", "page");
  await expect(page.getByRole("switch", {name:"Vinculación con LLM"})).toBeDisabled({timeout:45000});
  await page.getByRole("button", { name: "Administración", exact: true }).click();
  await page.getByRole("tab", { name: "Configuración de negocio", exact: true }).click();
  await selectBusinessCatalog("appearance");
  await page.getByRole("tab", { name: "Ingesta", exact: true }).click();
  await expect(page.getByTestId("upload-input")).toBeVisible();
  await page.setViewportSize({ width: 390, height: 844 });
  await expect(page.locator(".geography-tabs")).toHaveCount(0);
  await expect(page.getByRole("combobox", { name: "Compañía", exact: true })).toHaveCount(0);
  await expect(page.getByRole("tab", { name: "Ingesta", exact: true })).toHaveCount(0);
  await expect(page.getByTestId("upload-input")).toHaveCount(0);
  await expect(page.getByRole("tab", { name: "Configuración de negocio", selected: true })).toBeVisible();
  await expect(businessCatalog).toHaveValue("appearance");
  await expect(page.locator(".main-nav")).toHaveCSS("position", "fixed");
  const reportAction = page.getByTestId("generate-report-button");
  await expect(reportAction).toBeVisible();
  await expect(page.locator(".main-nav .nav-utility-start + #admin-nav")).toBeVisible();
  await expect(page.locator(".section-head .report-action")).toHaveCount(0);
  await page.getByRole("button", { name: "Comentarios", exact: true }).click();
  await expect(page.getByRole("tab", { name: "Qué dicen los clientes", exact: true })).toBeVisible();
  await expect(page.locator(".geography-tabs")).toBeVisible();
  await expect.poll(() => page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1)).toBe(true);
  await page.setViewportSize({ width: 1440, height: 900 });
  await expect(page.locator(".main-nav")).toHaveCSS("position", "sticky");
  await expect(reportAction).toBeVisible();
  await expect(page.locator(".main-nav .nav-utility-start + #admin-nav")).toBeVisible();
  await page.getByRole("button", { name: "Administración", exact: true }).click();
  await expect(page.getByRole("tab", { name: "Ingesta", exact: true })).toHaveCount(1);
  await page.getByRole("tab", { name: "Ingesta", exact: true }).click();
  await expect(page.getByTestId("upload-input")).toBeVisible();
});
