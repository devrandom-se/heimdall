# Överlämning: end-to-end-test av Heimdall mot Salesforce (steg 2)

Den här filen är skriven av Claude i en molnsession för att lämnas över till Claude Code på Johans maskin. Läs hela filen innan du börjar. **Fråga Johan innan du skriver något till GitHub** (push, PR, secrets, kommentarer).

## Mål

Ett GitHub Actions-workflow som kör Heimdall mot riktiga Salesforce-orgar:

1. Backup av en källorg med ett fast testdataset.
2. Ändringar i datat och en andra backup.
3. Restore av en post till en andra org.
4. Kontroll av resultatet mot `e2e/salesforce/expected.json`.

Det ska köras varje natt, manuellt och på utvalda PR:er. Innan workflowet skrivs ska hela flödet ha fungerat lokalt.

## Läget i repot (2026-12-15)

- **`main`** har:
  - CI (`.github/workflows/ci.yml`): `mvn verify` och `docker build` på varje PR och push. Alla 183 tester körs, även Testcontainers-testerna mot PostgreSQL.
  - AWS SDK 2.46.7 (#4).
  - CSRF-skydd i GUI:t (#6).
- **#5, Spring Boot 4.1:** öppen, med konflikt mot `main`. En löst och grön version finns på branchen `claude/boot4-on-main` (192 tester). Bygg e2e mot `main` (Boot 3.3). Det ska fungera oförändrat efter #5.
- **#2, MinIO/GCS:** öppen och röd, eftersom testets MinIO-image inte går att hämta längre. Det är författarens sak att fixa.
- **Den här branchen, `claude/e2e-prep`:** innehåller testdatat och skripten nedan. Inget av det är kört än, eftersom molnsessionen saknade Salesforce-inloggning.

## Det Johan gör först

1. Skapar två Developer Edition-orgar (developer.salesforce.com/signup): en **källorg** och en **restore-org**.
2. Loggar in med sf CLI:
   ```bash
   sf org login web --alias heimdall-source
   sf org login web --alias heimdall-restore
   ```

Fortsätt när `sf org list` visar båda.

## Fakta som redan är kontrollerade i koden

**Inloggning**
- Använd **client credentials**, inte JWT. `sf-metadata/deploy.sh <admin-email> <execution-user> <alias>` driftsätter:
  - objektet `Heimdall_Backup_Config__c`,
  - permission set `Heimdall_Admin`,
  - en External Client App `Heimdall_Backup` med client credentials-flöde för execution-användaren.
- Använd orgens egen användare som execution-användare (`sf org display --target-org <alias> --json | jq -r .result.username`). Då frågar skriptet inget interaktivt.
- Consumer Key och Consumer Secret måste hämtas för hand i Setup → External Client Apps → Heimdall Backup. Be Johan om det, och låt honom lägga in dem själv. De ska aldrig klistras in i chatten.
- Konfiguration för backupen:
  - `SALESFORCE_BASE_URL` = orgens instance URL,
  - `SALESFORCE_CLIENT_ID`, `SALESFORCE_CLIENT_SECRET`,
  - `SALESFORCE_ORG_ID`,
  - `SALESFORCE_GRANT_TYPE=client_credentials` (standardvärdet).

**Restore**
- Restore slås på av att `HEIMDALL_RESTORE_SANDBOX_NAME` inte är tom (`@ConditionalOnExpression` på `SandboxRestoreClient`). Restore-orgen behöver ingen riktig sandbox. Sätt:
  - `HEIMDALL_RESTORE_SANDBOX_NAME=e2e-restore`,
  - `HEIMDALL_RESTORE_SANDBOX_LOGIN_URL` = restore-orgens instance URL. Vid client credentials ska det vara instance URL, inte test.salesforce.com.
  - `HEIMDALL_RESTORE_SANDBOX_CLIENT_ID`, `HEIMDALL_RESTORE_SANDBOX_CLIENT_SECRET`.
- Kör `deploy.sh` mot restore-orgen också, så att den får samma External Client App.

**Postgres**
- Inställningar: `POSTGRES_URL`, `POSTGRES_USERNAME`, `POSTGRES_PASSWORD`.
- Heimdall skapar sina tabeller själv (`CREATE TABLE IF NOT EXISTS` i `PostgresService`). Det räcker med en tom databas, till exempel `postgres:16` i Docker.

**S3**
- Heimdalls kod har ingen inställning för egen endpoint (`aws.s3.endpoint` är bortkommenterad). AWS SDK 2.46.7 läser däremot miljövariabeln `AWS_ENDPOINT_URL_S3`. Peka den mot LocalStack. Sätt dummy-nycklar (`AWS_ACCESS_KEY_ID=test`, `AWS_SECRET_ACCESS_KEY=test`) och `AWS_S3_REGION=us-east-1`.
- SDK:n adresserar bucketen som subdomän (virtual-hosted), och det går inte att ändra utan kodändring. Använd därför `http://s3.localhost.localstack.cloud:4566`. Det namnet och dess subdomäner pekar på 127.0.0.1 i publik DNS. **Det här är inte provat.** Fungerar det inte är alternativet ett riktigt test-bucket i S3 med en egen IAM-roll. Fråga Johan i så fall.
- Skapa bucketen före körningen (`awslocal s3 mb s3://heimdall-e2e`, eller med aws CLI och `--endpoint-url`).

**Körning**
- Utan profil kör Heimdall backupjobbet vid start och avslutar sedan: `java -jar target/Heimdall-0.1.0.jar`.
- Avslutskoder: 0 = OK, 1 = jobbet misslyckades, 2 = klart men minst ett objekt misslyckades, stoppades eller hoppades över. Jobbsammanfattningen i slutet av loggen listar objekten.
- GUI:t startas med `SPRING_PROFILES_ACTIVE=web` och lyssnar på port 8080.
- Restore anropas med `POST /api/restore` och JSON `{"recordId": "...", "period": YYMM}`. **CSRF-skyddet är på:**
  1. Gör `GET /restore` och spara cookien `XSRF-TOKEN`.
  2. Läs token ur `<meta name="_csrf" content="...">`.
  3. Skicka den som headern `X-XSRF-TOKEN` tillsammans med cookien.
- Perioder är månader (`YYMM`). Två körningar samma månad hamnar i samma period. Den andra körningen hämtar bara det som ändrats sedan den förra (checkpoint på SystemModstamp och Id) och lagrar nya versioner.
- Första körningen skapar `Heimdall_Backup_Config__c`-poster för alla objekt i orgen och slår på backup för en standardlista. Kör sedan `e2e/salesforce/apex/limit-config.apex`, så att bara Account, Contact, Opportunity, Case och ContentVersion säkerhetskopieras. Heimdall behåller befintliga statusar, så det gäller för alla senare körningar.
- En Developer Edition-org tillåter cirka 15 000 API-anrop per dygn. Kör aldrig två e2e-jobb samtidigt mot samma org.

## Testdatat (`e2e/salesforce/`)

Alla poster har prefixet **`HE2E`**: i Account.Name, Contact.LastName, Opportunity.Name, Case.Subject och ContentVersion.Title. Kontrollerna ska bara räkna sådana poster, eftersom nya Developer Edition-orgar har egen exempeldata.

| Fil | Innehåll |
|---|---|
| `data/*.json`, `data/plan.json` | Testdata för `sf data import tree`: 5 Accounts, 5 Contacts, 3 Opportunities och 3 Cases med inbördes kopplingar. Täcker kantfall för CSV: kommatecken, citattecken, radbrytningar, tab, ÅÄÖ, CJK, emoji, tomma fält, lång text, en Contact utan Account och skottdag som födelsedatum. |
| `files/` | En textfil (UTF-8) och en PNG på 8×8 pixlar, som laddas upp som ContentVersion på Account "HE2E Nordic Outdoor AB". |
| `seed.sh <alias>` | Kör först `apex/reset.apex`, som tar bort tidigare HE2E-poster och tömmer papperskorgen för dem. Importerar sedan testdatat och laddar upp filerna. Kan köras om. |
| `mutate.sh <alias>` | Kör `apex/mutate.apex`, fas 2: ändrar 3 poster (en med ett fält som töms), raderar en Contact och ett Case, och laddar upp version 2 av textfilen. |
| `apex/limit-config.apex` | Begränsar backupen till de fem objekten. |
| `expected.json` | Förväntade antal efter seed och efter mutate, vilka poster som raderats och ändrats, och hur restore ska gå. |

**Inget av detta är kört.** Räkna med att justera småsaker: flaggor i sf CLI, att Apex kompilerar i orgen, och om `sf data create record` klarar `VersionData` i base64. För filuppladdning är `sf api request rest` mot `/sobjects/ContentVersion` ett alternativ.

## Arbetsgång

1. **Förbered orgarna:** kör `sf-metadata/deploy.sh` mot båda. Be Johan hämta Consumer Key och Secret och lägga dem i en lokal `.env.e2e`. Den ska vara gitignorerad, så kontrollera `.gitignore` och lägg till den vid behov. Kör `./e2e/salesforce/seed.sh heimdall-source`.
2. **Kör lokalt:** starta Postgres och LocalStack i Docker och skapa bucketen.
   1. Bygg med `mvn -B package -DskipTests` och kör backupjobbet. Förvänta avslutskod 0.
   2. Kör `limit-config.apex`, och sedan backupen en gång till om objektlistan ändrades.
   3. Jämför med `expected.json`, del `afterSeed`: antal poster i Postgres (tabellen `objects`) och CSV-filer i S3. Undersök själv tabellerna i `PostgresService` för att få rätt frågor.
   4. Kör `mutate.sh`, kör backupen igen och jämför med `afterMutate`: nya versioner, raderade poster och den nya filversionen.
   5. Starta GUI:t, gör en restore enligt `expected.json` → `restore`, och läs tillbaka posten i restore-orgen med `sf data query`.
3. **Skriv kontrollskriptet** (till exempel `e2e/verify.sh`, eller ett litet Java- eller Python-program) som gör jämförelserna ovan och avslutar med en annan kod än 0 vid fel. Lägg till ett `e2e/salesforce/README.md` som beskriver hur man kör allt.
4. **Skriv workflowet** `.github/workflows/e2e.yml`:
   - **När det körs:** `schedule` (en gång per natt), `workflow_dispatch`, och `pull_request` med etiketten `run-e2e`, men **bara för brancher i samma repo** (`github.event.pull_request.head.repo.full_name == github.repository`).
   - **PR:er från forkar:** använd aldrig `pull_request_target`, eftersom det ger kod från forkar tillgång till secrets. För en fork-PR kör Johan i stället `workflow_dispatch` på en branch efter granskning.
   - **Ett jobb i taget:** `concurrency: { group: salesforce-e2e, cancel-in-progress: false }`.
   - **Services:** Postgres och LocalStack.
   - **sf CLI i CI:** logga in med `sf org login sfdx-url` från secrets (hämta auth-URL:en med `sf org display --verbose --json`, fältet `sfdxAuthUrl`).
   - **Secrets** i en GitHub-environment `salesforce-e2e`: `SF_SOURCE_AUTH_URL`, `SF_SOURCE_CLIENT_ID`, `SF_SOURCE_CLIENT_SECRET`, `SF_RESTORE_AUTH_URL`, `SF_RESTORE_CLIENT_ID`, `SF_RESTORE_CLIENT_SECRET`. Instance URL och org-id kan läsas fram med sf CLI i jobbet.
   - **Vid fel:** ladda upp Heimdalls logg och kontrollskriptets utdata som artifact.
5. **Lägg in secrets**, efter att ha frågat Johan: `gh secret set <NAMN> --env salesforce-e2e`, med värdet från stdin eller en fil. Värdena får aldrig synas i terminalutskrifter eller chatten.
6. **PR:** push branchen och öppna en PR mot `main`, efter att ha frågat Johan. Kör `workflow_dispatch` på branchen och se att det blir grönt. Visa resultatet i PR:en.

## Klart när

- `e2e.yml` är grön på `workflow_dispatch` från PR-branchen, och PR:en är öppen mot `main`.
- Kontrollerna slår faktiskt larm: prova en gång lokalt att en ändrad förväntan i `expected.json` ger rött.
- README:n i `e2e/salesforce/` beskriver hur man kör flödet lokalt och hur man återställer orgarna med `seed.sh`.

## Separat uppgift, om Johan vill

Provkör Spring Boot 4 (#5) i den riktiga AWS-miljön. Bygg från `claude/boot4-on-main`. Tagga först nuvarande `:latest` som `:pre-boot4` i ECR, så att det går att gå tillbaka. Kör sedan `build-and-push.sh`, kör backupjobbet manuellt och kontrollera avslutskod och logg. Gör sist en restore via GUI:t. Med e2e-workflowet på plats kan samma prov i stället göras genom att köra `e2e.yml` på `claude/boot4-on-main`.
