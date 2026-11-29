# Dhan Cloud: F&O Futures OI Buildup Alert (ફક્ત alert, ક્યારેય order નહીં)

## આ શું કરે છે
- દર 1 મિનિટે 218 F&O stocks ના futures નો ભાવ અને OI Dhan માંથી લે છે (ફક્ત **1 request/મિનિટ**, એટલે તમારો bot અને PC tracker સુરક્ષિત રહે છે, અને **0 WebSocket**).
- ભાવ ±1% થી વધુ **અને** OI ±5% થી વધુ બદલાય ત્યારે alert આપે છે:
  - **LB** Long buildup = ભાવ ↑ + OI ↑ (નવી ખરીદી)
  - **SB** Short buildup = ભાવ ↓ + OI ↑ (નવું વેચાણ)
  - **SC** Short covering = ભાવ ↑ + OI ↓
  - **LU** Long unwinding = ભાવ ↓ + OI ↓
- OI બીજા 5% વધે ત્યારે એ જ stock નો alert ફરી આવે છે.
- દર 30 મિનિટે ટોચના 5 Long/Short buildup ની યાદી, અને 15:30 એ દિવસનો સાર.
- Alert Dhan Cloud ના **Logs/Terminal** માં દેખાય છે. Telegram ઉમેરો તો phone પર પણ આવે છે.

## Upload કેવી રીતે કરવું (Dhan Cloud ના docs માં ZIP upload નથી; code editor માં મૂકવાનો છે)
1. https://cloud.dhanhq.co ખોલો અને Dhan account થી login કરો.
2. **New Strategy** બનાવો, નામ: `fno-oi-alerts`.
3. Code Editor માં `main.py` ખોલો, અંદરનું બધું કાઢી નાખો, અને આ zip ની **`main.py` આખી copy-paste** કરો.
4. **Dependencies** ટેબમાં `dependencies.txt` ની લીટી નાખો:
   ```
   requests==2.34.2
   ```
5. `CLIENT_ID` અને `ACCESS_TOKEN` કંઈ કરવાની જરૂર નથી: Dhan Cloud login વખતે જાતે ભરે છે ("Account credentials, Auto-synced").
6. (મરજિયાત) Telegram: **Env Variables** ટેબમાં 2 variable ઉમેરો:
   - `TELEGRAM_BOT_TOKEN` = તમારા bot નો token (@BotFather માંથી)
   - `TELEGRAM_CHAT_ID` = તમારો chat id
   ન ઉમેરો તો alert ફક્ત Logs માં આવશે.
7. **Schedule**: સોમ–શુક્ર **09:10 થી 15:35**. 09:10 એ શરૂ કરવાથી ગઈકાલનું closing OI baseline તરીકે નોંધાય છે.
8. **Deploy** દબાવો. Code scanner pass થાય પછી strategy ચાલુ થશે. Logs માં આ દેખાવું જોઈએ:
   ```
   loading the instrument list ...
   236 stock futures (front month) loaded
   cycle ok · 218 futures
   ```

## Settings (main.py માં ઉપરના ભાગે)
| નામ | મૂળ | અર્થ |
|---|---|---|
| `PRICE_PCT` | 1.0 | ભાવ ઓછામાં ઓછો આટલા % બદલાય |
| `OI_PCT` | 5.0 | OI (open થી) ઓછામાં ઓછો આટલા % બદલાય |
| `OI_STEP` | 5.0 | એ જ stock નો alert ફરી ક્યારે આવે |
| `SUMMARY_MIN` | 30 | સારાંશ દર કેટલી મિનિટે |

## ધ્યાન રાખો
- **ખર્ચ:** Dhan Cloud credits વાપરે છે (signup પર 100 મફત). કલાકનો દર docs માં લખ્યો નથી, એટલે Dashboard માં **Credits & Usage → Cost Estimator** જોઈ લો. Credits 0 થાય તો strategy બંધ થઈ જાય છે.
- **Token:** Dhan token રોજ બદલાય છે. Dhan Cloud તેને જાતે sync કરે છે. Logs માં "token rejected" દેખાય તો Dhan Cloud માં ફરી login કરો.
- Dhan Cloud માં કંઈ સચવાતું નથી, એટલે દરરોજ નવી શરૂઆત થાય છે.
- આ script **ક્યારેય order મૂકતી નથી.**

## ચકાસ્યું (29-11-2026, Python 3.11, requests 2.34.2)
- Blocked કે જોખમી ગણાતા calls (file લખવી, os, subprocess, socket, eval/exec, Excel packages, port): **એક પણ નથી.**
- Logic tests: LB/SB/SC/LU, એ જ alert ફરી નહીં, OI બીજા 5% વધે તો ફરી alert: **OK**
- સાચા Dhan data પર 2 cycle: **236 futures load, 218 ના ભાવ મળ્યા, કોઈ error નથી.**
- Dhan Cloud પર જાતે deploy કરીને ચકાસ્યું **નથી** (તમારા Dhan Cloud account માં login જોઈએ). પહેલી વાર deploy કરો ત્યારે Logs જોઈ લેજો.
