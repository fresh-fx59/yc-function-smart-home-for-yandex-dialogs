# Yandex Cloud IoT setup — backup before deletion (2026-11-23)

All Yandex Cloud resources behind this function were deleted on 2026-11-23.
This folder is the record of what existed and how to rebuild it.

- `inventory.json` — full metadata snapshot taken just before deletion
  (registry, devices, certificates, function versions, Lockbox/KMS metadata,
  service accounts, role bindings, GitHub OIDC federation).
- Code: the deployed `$latest` version `d4eipmvjbvgl1s2bhp3d` (2025-11-18 15:48:54 UTC)
  was built by `cd.yml` from commit `6699ed1` (v0.16.3) of this repo.
  The repo history holds the code of every version.

## What was there

Cloud `cloud-1` (`b1g3usp5otsfnr55k6q7`), folder `default` (`b1gtg5rv0r91fuigheje`).

| Resource | ID | Name |
|---|---|---|
| IoT Core registry | `are2argbfe2hr8kg55u1` | aniko-iot-device-registry (1 cert, 1 password) |
| IoT device | `are3tumc1rl90r7kflvl` | watering-system — last MQTT activity 2026-04-13 |
| IoT device | `area23bk3dujmoc0jfe9` | wemos-d1-esp8266 (button pusher) — last 2026-10-06 |
| IoT device | `arej5n9p7nm14dqmsd68` | nodemcuv2-esp8266 (test) — last 2025-10-11 |
| IoT device | `aret0diin7qbiequj712` | esp8266-air-quality-manager — last 2026-01-25 |
| Cloud Function | `d4esl80o8e4aqbpq5kit` | smart-home-for-yandex-dialogs (Alice skill backend), 4 versions |
| Lockbox secret | `e6q048mq3p7o75ovuklj` | device-registry-data-55u1 (13 keys, values NOT saved) |
| KMS key | `abjp2m4nekn85u1rtho9` | kms-symmetric-key-no-rotation (encrypted the Lockbox secret) |
| Service account | `ajepimt8cnejg7ar4nc8` | github-functions-admin-sa-user-first (CI deploy) |
| Service account | `ajeufv9n9ogbu462kq09` | service-account-functions-admin-first (function runtime) |
| WIF OIDC federation | `ajepg768n8ms5sipcugh` | ci-cd-github-federation (+2 federated credentials) |
| Log group | `e234oeod57sh5e6jj6rr` | function logs |

Kept: the folder, the `default` VPC network and its 4 default subnets (free, auto-created).

## Why it was safe to delete

- No device talked to IoT Core after 2026-10-06.
- The button pusher moved to the watering Telegram bot in October 2026
  (personal-os vault: `projects/active/button-pusher-telegram.md`).
- The watering rig works through Telegram; it does not need this registry.

## Secrets

Secret values (device/registry passwords, device private keys) were not saved.
They only worked against the deleted registry, so they are useless now.
A rebuild creates new ones. The registry root CA is public: `rootCA.crt` in this repo.

## Rebuild outline

1. `yc iot registry create --name aniko-iot-device-registry` + `yc iot registry password add`.
2. `yc iot device create --registry-id <new> --name <name>` per device + password.
3. Create KMS key, Lockbox secret with keys listed in `inventory.json`
   (`lockbox_secret_metadata_values_not_saved.current_version.payload_entry_keys`).
4. Create both service accounts with the folder roles in `folder_access_bindings`.
5. Recreate the GitHub OIDC federation + federated credentials, set repo secrets,
   re-enable the `cd.yml` workflow and push to `main`.
6. Re-flash devices with the new registry/device IDs and passwords.
7. Point the Alice skill webhook to the new function URL.

The `cd.yml` deploy workflow was disabled on 2026-11-23, because its target no longer exists.
