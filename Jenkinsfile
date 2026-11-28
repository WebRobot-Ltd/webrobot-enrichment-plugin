// CI for the standalone SDK enrichment plugin — compiles the thin jar (against the PUBLISHED
// webrobot-plugin-sdk) and DEPLOYS it so the ETL runtime can load it, mirroring how the main ETL
// Jenkinsfile ships :example-plugin: upload jar + manifest to MinIO jars/<buildType>/plugins/ and
// register via the marketplace REST API (PluginDiscovery → adapter ServiceLoader picks up the
// WSourceStage/WPartitionStage). Separate from the main ETL build (the SDK plugin is decoupled).
//
// Secrets come from Jenkins credentials (NOT hardcoded): map these credential IDs to the same
// values the ETL job uses — github-packages-token, minio-access-key, minio-secret-key,
// webrobot-api-admin-key.
pipeline {
    agent {
        kubernetes {
            yaml '''
apiVersion: v1
kind: Pod
spec:
  imagePullSecrets:
  - name: docker-config-secret
  containers:
  - name: gradle-playwright
    image: ghcr.io/webrobot-ltd/jenkins-agent-web:latest
    command: ["sleep"]
    args: ["infinity"]
    tty: true
    resources:
      requests: { cpu: "500m", memory: "1500Mi" }
      limits:   { cpu: "2",    memory: "3Gi" }
'''
        }
    }

    parameters {
        choice(name: 'BUILD_TYPE', choices: ['development', 'production'], description: 'Plugin channel (MinIO jars/<BUILD_TYPE>/plugins/)')
        booleanParam(name: 'ENABLE_PLUGIN', defaultValue: false, description: 'Register the plugin as enabled (auto-load) — false = upload only')
        // API admin key as a PARAMETER (not a credential) so a missing value never fails the binding;
        // registration is optional — empty = build + upload only (register later via the marketplace API).
        password(name: 'API_ADMIN_KEY', defaultValue: '', description: 'super-admin API key to auto-register/enable the plugin (optional)')
    }

    environment {
        PLUGIN_ID      = 'webrobot-enrichment-plugin'
        PLUGIN_VERSION = '0.1.0'
        // Jenkins credentials only — NEVER hardcode secrets (this repo is PUBLIC).
        GITHUB = credentials('github-token-1')   // _USR = actor, _PSW = token WITH packages access (reads the published SDK)
        MINIO  = credentials('minio-creds')    // _USR = access key, _PSW = secret (plugin jar store)
        MINIO_ENDPOINT = 'http://minio.nuvolaris.svc.cluster.local:9000'   // in-cluster: the public name depends on the metaglobe.finance DNS
        MINIO_BUCKET   = 'sparklogs-data'
        MINIO_ALIAS    = 'minio-local'
        API_ENDPOINT   = 'http://webrobot-jersey-api-service.webrobot.svc.cluster.local:8020'
    }

    stages {
        stage('Build jar') {
            steps {
                container('gradle-playwright') {
                    sh '''
                        echo "📦 Building ${PLUGIN_ID}-${PLUGIN_VERSION} against published webrobot-plugin-sdk..."
                        # the gradle-playwright agent has gradle on PATH (same as the ETL Jenkinsfile) — no wrapper needed
                        GITHUB_ACTOR="${GITHUB_USR}" GITHUB_TOKEN="${GITHUB_PSW}" gradle --no-daemon clean jar generateManifest
                        ls -lh build/libs/
                        # generateManifest fallisce se uno stage del codice non e' dichiarato:
                        # meglio fermarsi qui che pubblicare un catalogo incompleto in silenzio.
                        ls -l build/${PLUGIN_ID}-manifest.json
                    '''
                }
            }
        }

        stage('Deploy to MinIO + register') {
            steps {
                container('gradle-playwright') {
                    sh '''
                        set -e
                        PLUGIN_JAR=$(ls build/libs/${PLUGIN_ID}-*.jar | head -1)
                        JAR_NAME="${PLUGIN_ID}-${BUILD_NUMBER}.jar"
                        DEST="${MINIO_ALIAS}/${MINIO_BUCKET}/jars/${BUILD_TYPE}/plugins/${JAR_NAME}"
                        JAR_S3A="s3a://${MINIO_BUCKET}/jars/${BUILD_TYPE}/plugins/${JAR_NAME}"
                        MANIFEST_S3A="s3a://${MINIO_BUCKET}/jars/${BUILD_TYPE}/plugins/${PLUGIN_ID}-manifest.json"

                        # mc client
                        # dl.min.io risponde 410 Gone (MinIO ha ritirato i download pubblici): release fissata da GitHub, come la build ETL
                        [ -x /tmp/mc ] || ( curl -fsSL --retry 3 --retry-delay 5 -o /tmp/mc https://github.com/minio/mc/releases/download/RELEASE.2025-08-13T08-35-41Z/mc.linux-amd64.RELEASE.2025-08-13T08-35-41Z && chmod +x /tmp/mc )
                        /tmp/mc alias set ${MINIO_ALIAS} ${MINIO_ENDPOINT} ${MINIO_USR} ${MINIO_PSW} --insecure

                        echo "⬆️  Uploading ${PLUGIN_JAR} → ${DEST}"
                        /tmp/mc cp "${PLUGIN_JAR}" "${DEST}" --insecure

                        # Manifest.
                        #
                        # ⚠️ Qui prima c'era un heredoc con "stages": ["landRegistry","gdelt"] — un elenco di
                        # STRINGHE. Il sincronizzatore della piattaforma si aspetta invece oggetti StageSpec
                        # (stage_name, aliases, arg_schema, description), quindi non riusciva a leggerne
                        # nessuno: il plugin risultava installato e attivo, ma i suoi stage non comparivano
                        # nel catalogo — e un catalogo incompleto non da' errore, semplicemente non mostra
                        # nulla. L'elenco era anche fermo a 2 stage su 31.
                        #
                        # Il commento accanto diceva "the stages are discovered from the jar via
                        # ServiceLoader": vero per l'ESECUZIONE, non per il CATALOGO, che si alimenta solo
                        # da questo file. Ora il manifest lo genera la build dalle sorgenti Scala.
                        python3 - "build/${PLUGIN_ID}-manifest.json" "${BUILD_NUMBER}" "${BUILD_TYPE}" "${ENABLE_PLUGIN}" <<'PY'
import json, sys
percorso, build_number, build_type, enabled = sys.argv[1:5]
m = json.load(open(percorso))
# NIENTE buildNumber/buildType qui: PluginMetadata non li modella e NON ignora i campi sconosciuti,
# quindi la loro sola presenza faceva fallire la deserializzazione dell'INTERO manifest —
# "Unrecognized field buildNumber" — e con essa la pubblicazione di ogni stage. Il manifest li
# conteneva da sempre: e' per questo che il catalogo non ha mai visto nulla di questo plugin.
# Il numero di build resta comunque tracciato: sta nel nome del jar e nella riga di installazione.
m["enabled"] = enabled.lower() == "true"
json.dump(m, open("/tmp/manifest.json", "w"), indent=2, ensure_ascii=False)
print(f'manifest: {len(m["stages"])} stage')
PY
                        /tmp/mc cp /tmp/manifest.json "${MINIO_ALIAS}/${MINIO_BUCKET}/jars/${BUILD_TYPE}/plugins/${PLUGIN_ID}-manifest.json" --insecure

                        # Register with the marketplace — SAME endpoint/payload the ETL Jenkinsfile uses
                        # for example-plugin: POST /api/webrobot/api/admin/plugin-installations. The runtime
                        # then resolves the jar (PluginDiscovery) and the adapter ServiceLoader loads the
                        # WSourceStage/WPartitionStage. spark_mixed = legacy registry + SDK adapter.
                        if [ -n "${API_ADMIN_KEY}" ]; then
                          cat > /tmp/payload.json << EOF
{
  "pluginId": "${PLUGIN_ID}",
  "pluginType": "spark_mixed",
  "buildType": "${BUILD_TYPE}",
  "buildNumber": ${BUILD_NUMBER},
  "version": "${PLUGIN_VERSION}",
  "jarPath": "${JAR_S3A}",
  "manifestPath": "${MANIFEST_S3A}",
  "enabled": ${ENABLE_PLUGIN},
  "organizationId": null,
  "description": "Enrichment su fonti pubbliche gratuite, nessuna chiave API - Build ${BUILD_NUMBER}"
}
EOF
                          # La chiave NON passa dalla riga di comando: Jenkins traccia i comandi con
                          # set -x, e API_ADMIN_KEY e' un parametro semplice, non una credenziale
                          # mascherata — finiva quindi in chiaro nel log della console, leggibile da
                          # chiunque abbia accesso a Jenkins. Qui va in un file di configurazione di
                          # curl scritto con la tracciatura spenta.
                          set +x
                          umask 077
                          printf 'header = "X-API-Key: %s"\n' "${API_ADMIN_KEY}" > /tmp/curl-auth.cfg
                          set -x

                          echo "🔌 Registering via ${API_ENDPOINT}/api/webrobot/api/admin/plugin-installations ..."
                          HTTP_CODE=$(curl -s -K /tmp/curl-auth.cfg -X POST "${API_ENDPOINT}/api/webrobot/api/admin/plugin-installations" \
                            -H "Content-Type: application/json" \
                            -d @/tmp/payload.json -o /tmp/resp.json -w "%{http_code}")
                          echo "HTTP ${HTTP_CODE}: $(cat /tmp/resp.json 2>/dev/null)"
                          if [ "${HTTP_CODE}" = "200" ] || [ "${HTTP_CODE}" = "201" ]; then
                            PLUGIN_DB_ID=$(grep -o '"id":[^,}]*' /tmp/resp.json | head -1 | cut -d':' -f2 | tr -d ' ')
                            if [ "${ENABLE_PLUGIN}" = "true" ] && [ -n "${PLUGIN_DB_ID}" ]; then
                              # ⚠️ Il prefisso e' /api/webrobot/api/... come nella registrazione qui sopra.
                              # Senza il primo /api questa chiamata ha sempre restituito 404, e con
                              # `|| true` in coda il fallimento non fermava nulla: l'abilitazione via
                              # pipeline non ha quindi mai funzionato, ed e' anche la ragione per cui la
                              # sincronizzazione degli stage non e' mai partita da qui.
                              curl -s -K /tmp/curl-auth.cfg -X POST "${API_ENDPOINT}/api/webrobot/api/admin/plugin-installations/${PLUGIN_DB_ID}/enable" \
                                -w "\nenable HTTP %{http_code}\n" || true
                            fi
                            rm -f /tmp/curl-auth.cfg
                          else
                            rm -f /tmp/curl-auth.cfg
                            echo "⚠️ registration failed (jar+manifest ARE uploaded — register/enable via the marketplace API later)"
                          fi
                        else
                          echo "ℹ️ No API key — jar+manifest uploaded; register/enable via the marketplace API later."
                        fi
                        echo "✅ ${JAR_S3A}"
                    '''
                }
            }
        }
    }

    post {
        success { echo "✅ ${env.PLUGIN_ID} built + deployed to jars/${params.BUILD_TYPE}/plugins/ (enabled=${params.ENABLE_PLUGIN})" }
        always  { archiveArtifacts artifacts: 'build/libs/*.jar', allowEmptyArchive: true }
    }
}
