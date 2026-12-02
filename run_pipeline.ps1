
param(
    [ValidateSet("demo", "full", "validation")]
    [string]$Mode = "demo",

    [switch]$Benchmarks,
    [switch]$Build
)

$ErrorActionPreference = "Stop"

Set-Location $PSScriptRoot

$Debut = Get-Date
$RunId = Get-Date -Format "yyyyMMdd_HHmmss"
$Dossier = Join-Path $PSScriptRoot "resultats/executions/$RunId"

New-Item -ItemType Directory -Force -Path $Dossier | Out-Null

$Journal = Join-Path $Dossier "pipeline.log"
$Etapes = @()
$Statut = "SUCCESS"
$Erreur = $null

$Profils = @(
    "compose",
    "--profile", "hdfs",
    "--profile", "spark",
    "--profile", "mongo"
)

function Journaliser {
    param([string]$Message)

    $Ligne = "$(Get-Date -Format 'yyyy-MM-dd HH:mm:ss') | $Message"

    Write-Host $Ligne
    Add-Content -Path $Journal -Value $Ligne
}

function Executer {
    param(
        [string]$Programme,
        [string[]]$Arguments
    )

    $AnciennePreference = $ErrorActionPreference

    try {
        $ErrorActionPreference = "Continue"

        & $Programme @Arguments 2>&1 |
            ForEach-Object { "$_" } |
            Tee-Object -FilePath $Journal -Append

        $Code = $LASTEXITCODE
    }
    finally {
        $ErrorActionPreference = $AnciennePreference
    }

    if ($Code -ne 0) {
        throw "$Programme a echoue : code $Code"
    }
}

function Etape {
    param(
        [string]$Nom,
        [scriptblock]$Action
    )

    Journaliser "START | $Nom"

    $Chrono = [Diagnostics.Stopwatch]::StartNew()
    $Etat = "SUCCESS"

    try {
        & $Action
        Journaliser "PASS | $Nom"
    }
    catch {
        $Etat = "FAIL"
        Journaliser "FAIL | $Nom | $_"
        throw
    }
    finally {
        $Chrono.Stop()

        $script:Etapes += [PSCustomObject]@{
            etape = $Nom
            statut = $Etat
            duree_s = [Math]::Round(
                $Chrono.Elapsed.TotalSeconds, 2
            )
        }
    }
}

function Attendre {
    param(
        [string]$Nom,
        [scriptblock]$Verification,
        [int]$Timeout = 300
    )

    $Limite = (Get-Date).AddSeconds($Timeout)

    while ((Get-Date) -lt $Limite) {
        try {
            if (& $Verification) {
                Journaliser "READY | $Nom"
                return
            }
        }
        catch {
            # Service encore en cours de demarrage
        }

        Start-Sleep -Seconds 5
    }

    throw "Timeout : $Nom indisponible"
}

function Lancer-Spark {
    param([string]$Fichier)

    Executer -Programme "docker" -Arguments (
        $Profils + @(
            "exec", "-T", "jupyter",
            "spark-submit",
            "/home/jovyan/work/$Fichier"
        )
    )
}

function Verifier-HDFS {
    param([string]$Chemin)

    Executer -Programme "docker" -Arguments (
        $Profils + @(
            "exec", "-T", "namenode",
            "hdfs", "dfs", "-test", "-e", $Chemin
        )
    )
}

try {
    Journaliser "=================================="
    Journaliser "NYC TAXI DEMAND - BIG DATA PIPELINE"
    Journaliser "MODE : $Mode"
    Journaliser "RUN  : $RunId"
    Journaliser "=================================="

    Etape "Verification environnement" {
        Executer "docker" @("info", "--format", "{{.ServerVersion}}")
        Executer "docker" @("compose", "version")
        Executer "python" @("--version")
        Executer "docker" ($Profils + @("config", "--quiet"))
    }

    if ($Build) {
        Etape "Construction image Spark" {
            Executer "docker" (
                $Profils + @("build", "jupyter")
            )
        }
    }

    Etape "Demarrage cluster" {
        Executer "docker" (
            $Profils + @("up", "-d", "--no-build")
        )
    }

    Etape "Disponibilite HDFS" {
        Attendre "HDFS - 3 DataNodes" {
            $Rapport = & docker compose exec -T namenode hdfs dfsadmin -report 2>$null

            if ($LASTEXITCODE -ne 0) {
                return $false
            }

            return (($Rapport -join "`n") -match "Live datanodes \(3\)")
        }

        Executer "docker" (
            $Profils + @(
                "exec", "-T", "namenode",
                "hdfs", "dfsadmin", "-safemode", "wait"
            )
        )
    }

    Etape "Disponibilite Spark" {
        Attendre "Spark - 2 workers ALIVE" {
            $Master = Invoke-RestMethod `
                -Uri "http://localhost:8080/json/" `
                -TimeoutSec 5

            $Workers = @(
                $Master.workers |
                    Where-Object { $_.state -eq "ALIVE" }
            )

            return ($Workers.Count -eq 2)
        }
    }

    Etape "Disponibilite Jupyter" {
        Attendre "Jupyter" {
            $Reponse = Invoke-WebRequest `
                -Uri "http://localhost:8888/api/status" `
                -UseBasicParsing `
                -TimeoutSec 5

            return ($Reponse.StatusCode -eq 200)
        }
    }

    Etape "Disponibilite MongoDB" {
        Attendre "MongoDB - 2 shards" {
            $JS = "if (db.adminCommand({listShards:1}).shards.length !== 2) quit(1)"

            & docker compose exec -T mongo-router `
                mongosh --quiet --eval $JS 2>$null |
                Out-Null

            return ($LASTEXITCODE -eq 0)
        }
    }

    if ($Mode -eq "full") {

        Etape "01 - Acquisition des donnees" {
            Executer "python" @(
                "travail/01_telecharger_donnees.py"
            )

            $Fichiers = @{
                "yellow_tripdata_2024-01.parquet" = 49961641
                "yellow_tripdata_2024-02.parquet" = 50349284
                "yellow_tripdata_2024-03.parquet" = 60078280
                "taxi_zone_lookup.csv" = 12331
            }

            foreach ($Nom in $Fichiers.Keys) {
                $Chemin = Join-Path "donnees" $Nom

                if (!(Test-Path $Chemin)) {
                    throw "Fichier absent : $Nom"
                }

                if ((Get-Item $Chemin).Length -ne $Fichiers[$Nom]) {
                    throw "Taille inattendue : $Nom"
                }
            }
        }

        Etape "Ingestion HDFS" {
            Executer "docker" (
                $Profils + @(
                    "exec", "-T", "namenode",
                    "hdfs", "dfs", "-mkdir", "-p",
                    "/brut/taxis"
                )
            )

            Executer "docker" (
                $Profils + @(
                    "exec", "-T", "namenode",
                    "hdfs", "dfs", "-put", "-f",
                    "/donnees/yellow_tripdata_2024-01.parquet",
                    "/donnees/yellow_tripdata_2024-02.parquet",
                    "/donnees/yellow_tripdata_2024-03.parquet",
                    "/donnees/taxi_zone_lookup.csv",
                    "/brut/taxis/"
                )
            )
        }

        Etape "02 - Nettoyage et grille" {
            Lancer-Spark "02_nettoyage_grille.py"
        }

        if ($Benchmarks) {
            Etape "03 - Benchmarks Parquet" {
                Lancer-Spark "03_benchmarks_parquet.py"
            }
        }

        Etape "04 - Machine Learning" {
            Lancer-Spark "04_modele_mllib.py"
        }

        Etape "05 - MongoDB et indexation" {
            Lancer-Spark "05_vers_mongodb_et_tests.py"
        }
    }

    Etape "Verification des donnees existantes" {
        Verifier-HDFS "/propre/taxis_trajets/_SUCCESS"
        Verifier-HDFS "/propre/grille_zone_heure/_SUCCESS"
        Verifier-HDFS "/propre/predictions_test/_SUCCESS"

        $JS = "if (db.previsions_taxis.countDocuments({version_modele:'rf_v1'}) !== 100992) quit(1)"

        Executer "docker" (
            $Profils + @(
                "exec", "-T", "mongo-router",
                "mongosh", "projet", "--quiet",
                "--eval", $JS
            )
        )
    }

    if ($Mode -in @("full", "validation")) {

        Etape "07 - Validation qualite" {
            Lancer-Spark "07_validation_qualite.py"

            Copy-Item `
                "travail/validation_qualite.json" `
                $Dossier
        }
    }

    if ($Mode -eq "full" -and $Benchmarks) {

        Etape "08 - Benchmarks avances" {
            Lancer-Spark "08_benchmarks_avances.py"

            Copy-Item "travail/08_benchmarks_avances.json" $Dossier
            Copy-Item "travail/08_performances.csv" $Dossier
            Copy-Item "travail/08_stockage.csv" $Dossier
        }
    }

    if ($Mode -in @("demo", "full")) {

        Etape "06 - Dashboard" {
            Executer "python" @("-c", "import pymongo")

            $DejaActif = $false

            try {
                $Reponse = Invoke-WebRequest `
                    -Uri "http://127.0.0.1:8500" `
                    -UseBasicParsing `
                    -TimeoutSec 5

                $DejaActif = ($Reponse.StatusCode -eq 200)
            }
            catch {}

            if (!$DejaActif) {
                Start-Process `
                    -FilePath "python" `
                    -ArgumentList "travail/06_dashboard_demo.py" `
                    -WorkingDirectory $PSScriptRoot `
                    -RedirectStandardOutput (Join-Path $Dossier "dashboard_stdout.log") `
                    -RedirectStandardError (Join-Path $Dossier "dashboard_stderr.log")
            }

            Attendre "Dashboard" {
                $R = Invoke-WebRequest `
                    -Uri "http://127.0.0.1:8500" `
                    -UseBasicParsing `
                    -TimeoutSec 5

                return ($R.StatusCode -eq 200)
            } -Timeout 60

            Start-Process "http://127.0.0.1:8500"
        }
    }
}
catch {
    $Statut = "FAIL"
    $Erreur = $_.Exception.Message
    Journaliser "ERREUR : $Erreur"
}
finally {
    $Rapport = [PSCustomObject]@{
        projet = "Sujet 04 - NYC Taxi Demand"
        run_id = $RunId
        mode = $Mode
        statut = $Statut
        debut = $Debut.ToString("o")
        fin = (Get-Date).ToString("o")
        duree_totale_s = [Math]::Round(
            ((Get-Date) - $Debut).TotalSeconds, 2
        )
        erreur = $Erreur
        etapes = $Etapes
    }

    $Rapport |
        ConvertTo-Json -Depth 10 |
        Set-Content -Encoding UTF8 `
            (Join-Path $Dossier "rapport_execution.json")

    Write-Host ""
    Write-Host "===== BILAN FINAL ====="

    $Etapes | Format-Table -AutoSize

    Write-Host "Statut : $Statut"
    Write-Host "Resultats : $Dossier"
}

if ($Statut -eq "FAIL") {
    exit 1
}

exit 0
