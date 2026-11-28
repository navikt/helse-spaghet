# Spaghet

![Bygg og deploy](https://github.com/navikt/helse-spaghet/actions/workflows/main.yml/badge.svg)

Samler data om behandlingene i Spleis og Spesialist til dataanalyse, og forteller på Slack om vedtaksperioder som venter.

## Hva appen gjør

- **Data til analyse:** Lagrer hendelser om vedtaksperioder, søknader, inntektsmeldinger, godkjenninger, varsler, annulleringer og saker som er lagt på vent. Dataene strømmes videre til BigQuery og brukes i analysene og dataproduktene til teamet.
- **Vedtaksperioder som venter:** Holder oversikt over hva vedtaksperiodene venter på. Appen sier fra på Slack om vedtaksperioder som har stått fast lenge, og sender jevnlig en oppsummering av hva som venter.

## Integrasjoner

- **Mottar** hendelser på rapiden, de fleste fra Spleis og Spesialist, og tidsstyrte hendelser fra Sprute.
- **Henter** fødselsnummer og aktør-ID fra Speed, og ekstern dokument-ID for inntektsmeldinger fra Spedisjon.
- **Sender** meldingene til Slack som `slackmelding` på rapiden, og Spammer poster dem.
- **Deler** databasen med BigQuery gjennom Datastream. Oppsettet ligger i sp-bigquery-terraform, og modellene i sp-dbt.

## Henvendelser

Spørsmål knyttet til koden eller prosjektet kan stilles som issues her på GitHub.

### For NAV-ansatte

Interne henvendelser kan sendes via Slack i kanalen [#helseytelser](https://nav-it.slack.com/archives/CD1KVMPJ6).
