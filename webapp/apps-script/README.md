# EDC NPS Lens WebApp

WebApp estática en Google Apps Script. Publica el snapshot generado por la aplicación local y conserva la misma navegación, cifras, racionales y evidencias en las vistas públicas. Los filtros NPS quedan fijados al contexto publicado; los criterios causales permanecen explícitos e independientes.

1. Crea una hoja de cálculo dentro del dominio BBVA y copia esta carpeta en un proyecto Apps Script.
2. Con la cuenta administradora inicial (o una cuenta administradora autorizada si ya existe configuración), verifica primero las cabeceras y conserva una copia de seguridad. La función `setupNpsLensWebApp_` es privada y no aparece en el selector del editor. Añade temporalmente `function ejecutarSetup() { return setupNpsLensWebApp_(); }`, guarda, selecciona `ejecutarSetup` y ejecútala. Elimina la función auxiliar antes de desplegar. La instalación reutiliza la hoja configurada o crea **EDC NPS Lens · Administración**, registra al ejecutor autorizado y muestra sus enlaces en el registro de ejecución. También admite parámetros explícitos para instalaciones avanzadas.
3. Despliega como WebApp para usuarios del dominio.
4. Entra como administrador y utiliza **Importar** para validar el ZIP generado en **Ingesta → Publicación Web** de la aplicación local. La WebApp exige las variantes completa y sin Evolución NPS, valida el límite de 30 MB y genera ambas presentaciones nativas de Google Slides antes de activar la edición.
   La transferencia del ZIP se realiza en bloques pequeños desde el navegador y se recompone temporalmente en Drive antes de validarlo. Esto evita el canal especial de subida de formularios de `google.script.run`, que puede fallar antes de ejecutar la función de servidor con el mensaje genérico `Form upload failed. Please try again.`.

El HTML inicial solo contiene el contexto de acceso. El shell analítico se guarda comprimido, se recupera bajo demanda y se cachea por edición. Las tablas de datos permanecen exclusivamente en la aplicación local. Las fichas de escenarios muestran la distribución completa `Score n : n comentarios`, calculada en la App antes de limitar los ejemplos. La nota media pondera cada score por su número de respuestas, cuenta una vez cada comentario aunque tenga varios vínculos y excluye scores no válidos. La App y la WebApp muestran los mismos valores ya formateados, sin redondearlos de nuevo. La WebApp no recalcula dashboards ni causalidad; `snapshot_load` mide el tiempo completo de recuperación y descompresión en el navegador.

**Administración** incluye Panel de control, Adopción, Analítica, Suscripciones, Configuración de negocio y Logs. Solo se habilita mediante acceso directo y sesión administrativa válida; las entradas newsletter son de lectura. Suscripciones conserva la audiencia por Owner Support Company, con destinatarios activos e inactivos, prueba previa y envío definitivo. Logs reúne telemetría e histórico de envíos. Informe abre la presentación de la edición seleccionada.

La narrativa conserva la jerarquía `Tópico > problema` desde los comentarios hasta los casos `Tópico > problema: tarea → síntoma`. Los rankings mantienen el nivel de palanca o subpalanca seleccionado. Las tablas publican su orden de columnas explícitamente: la confianza semántica aparece al final y en porcentaje; la tasa foco y la similitud textual no se muestran. La newsletter solo conecta el foco principal con evidencia del mismo tópico. Estas etiquetas son de presentación y no modifican fingerprints, clasificación ni cruces.

El snapshot Web fija el canal `Web`. El enlace de presentación de la newsletter es estable y resuelve en cada acceso la variante definida por el control global **Evolución NPS**.

El contrato de publicación `5.1` identifica cada edición exclusivamente por Owner Support Company, periodo y método causal. Incluye únicamente las pantallas analíticas ya calculadas; excluye los datasets de NPS y Helix. Las antiguas ediciones 5.0 siguen siendo legibles mediante una proyección sin datos locales. Las taxonomías, modelos y corpus de
restauración permanecen en el snapshot taxonómico local independiente y no se incluyen
en el ZIP de la WebApp. El generador limita además `publication.json` a 20 MB antes de
crear el archivo, por debajo del límite de contenido descomprimido de Apps Script.

En local: `make WebApp` abre la última edición disponible en Descargas en `http://127.0.0.1:8625`.

### Alineación con la iteración 26

Las nuevas publicaciones incluyen el diagnóstico de población en **Causalidad → Situación del periodo**, también si el cruce no está disponible. Las cifras, coberturas, N1/N2 y motivos de exclusión se leen de `screens.linking.diagnostics`; la WebApp no recalcula matches ni porcentajes. Las ediciones antiguas sin este campo siguen mostrándose sin inventar valores.

Las tablas locales de Datos conservan la identidad y el estado `match_status` de NPS y los atributos de Helix. No se publican en la WebApp. Las respuestas `non_matchable` no desaparecen del NPS global.

El método publicado sigue siendo inmutable: las nuevas ediciones usan la preferencia local (por defecto `broken_journeys`), y `executive_journeys` continúa disponible cuando se publica expresamente. No se reclasifican las ediciones existentes.

Para aplicar cambios en Google Apps Script, actualiza los archivos modificados de `apps-script/` y vuelve a desplegar. Ejecuta el setup privado mediante el procedimiento anterior solo si cambia el contrato de administración o falta configuración. Para incorporar los datos corregidos y su trazabilidad, generar e importar un ZIP nuevo desde la aplicación local; actualizar el HTML no reprocesa snapshots antiguos. El nuevo contrato de importación es `5.1`.

La identidad corporativa y la firma bIA se definen en `src/nps_lens/design/brand.py`. `python scripts/prepare_brand.py` genera las fuentes WOFF2, las firmas, `BrandIdentity.html`, `00_Brand.gs` y los recursos de frontend desde esa fuente común (dependencias de build). Al actualizar la WebApp, incluye también estos archivos generados. El asunto de todos los envíos, incluidas las pruebas, comienza por `[bIA]`.
