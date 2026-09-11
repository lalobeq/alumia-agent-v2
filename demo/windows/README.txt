==============================================================================
 ALUMIA RELAY AGENT - WINDOWS DEMONSTRATION
 How to install it, start it, and watch it work.
==============================================================================

This folder is everything you need. Copy the whole thing to C:\Alumia and
nothing inside it has to be edited.


------------------------------------------------------------------------------
 WHAT IS IN HERE
------------------------------------------------------------------------------

  alumia-relay-agent.exe     The product. Receives passings from MYLAPS Timing
                             & Scoring, writes every one to disk, and forwards
                             them to a web server.

  demoserver.exe             A stand-in for the Alumia web server. It shows the
                             results page. Everything it holds is in memory, so
                             stopping it loses the race.

  alumia.toml                The agent's configuration. Already filled in.

  run-demoserver.bat         Double-click this to start the demo server.
  run-agent-foreground.bat   A fallback, for a laptop where Administrator
                             rights cannot be had.

  README.txt                 This file.

If the two .exe files are missing, they are built on the Mac with:

      make cross          ->  bin\alumia-relay-agent.exe
      make cross-demo     ->  bin\demoserver.exe


------------------------------------------------------------------------------
 BEFORE YOU START
------------------------------------------------------------------------------

  * Administrator rights. Installing a Windows service and adding firewall
    rules both need them. Nothing else on this page does.

  * The IP address of this laptop. Open a Command Prompt and run:

        ipconfig

    Look for "IPv4 Address" under your active adapter, something like
    192.168.100.11. Write it down. The Mac that plays the timing system
    needs it.

  * Both machines on the same network.

HOW THE PIECES FIT

  Timing & Scoring dials the agent - the agent never dials out to it. So the
  Mac connects IN to this laptop on port 5000, and the demo server sits on
  this same laptop because the agent is only allowed to upload over plain
  http to itself.

      MAC                                THIS WINDOWS LAPTOP
      fakefeed  ------ TCP 5000 ------>   alumia-relay-agent.exe
      (plays T&S)      the passings           |
                                              v  127.0.0.1:8099
      your phone ------- :8099 -------->   demoserver.exe
                                          results page + /control


------------------------------------------------------------------------------
 STEP 1 - COPY THE FOLDER
------------------------------------------------------------------------------

Copy this whole folder to:

      C:\Alumia

Everything inside refers to itself, so the folder can sit anywhere, but the
rest of these instructions say C:\Alumia.


------------------------------------------------------------------------------
 STEP 2 - CHECK THE CONFIGURATION BEFORE WINDOWS DOES
------------------------------------------------------------------------------

Open a Command Prompt (press the Windows key, type cmd, press Enter) and run:

      cd C:\Alumia
      alumia-relay-agent.exe validate -config C:\Alumia\alumia.toml

It prints everything it understood and ends with:

      C:\Alumia\alumia.toml is valid.

Do this first. It is the step that finds a mistake while nobody is watching,
and it shows you the full paths that the short ones in the file turned into.

If it lists problems instead, it lists ALL of them at once - it is a
checklist, not one error per attempt.


------------------------------------------------------------------------------
 STEP 3 - OPEN TWO PORTS IN THE FIREWALL
------------------------------------------------------------------------------

You need an Administrator Command Prompt for this: press the Windows key,
type cmd, then press Ctrl+Shift+Enter. The title bar will say Administrator.

Each of these is ONE line, however it looks here. Copy and paste them.

      netsh advfirewall firewall add rule name="Alumia passings" dir=in action=allow protocol=TCP localport=5000
      netsh advfirewall firewall add rule name="Alumia page" dir=in action=allow protocol=TCP localport=8099

  Port 5000  lets the Mac send passings to the agent.
  Port 8099  lets you open the results page and the presenter control from
             another machine or from your phone.

Each command should answer "Ok."


------------------------------------------------------------------------------
 STEP 4 - INSTALL AND START THE SERVICE
------------------------------------------------------------------------------

In the same Administrator Command Prompt:

      cd C:\Alumia
      alumia-relay-agent.exe service install -config C:\Alumia\alumia.toml
      alumia-relay-agent.exe service start
      alumia-relay-agent.exe service status

You should see:

      registering AlumiaRelayAgent with config C:\Alumia\alumia.toml
      AlumiaRelayAgent installed
      start it with:  alumia-relay-agent service start
      AlumiaRelayAgent started
      AlumiaRelayAgent: running

READ THE PATH it prints. A wrong configuration path is the classic way a
Windows service fails, and it fails at START, long after anybody remembers
what was typed.

The service is set to start automatically, so it comes back by itself when
the laptop is switched on.

IF ADMINISTRATOR RIGHTS ARE REFUSED: skip this step and double-click
run-agent-foreground.bat instead. It does everything except prove the
service story, and needs no privileges. Leave its window open; Ctrl+C
stops it.


------------------------------------------------------------------------------
 STEP 5 - START THE DEMO SERVER
------------------------------------------------------------------------------

Double-click:

      run-demoserver.bat

Leave the window it opens alone - the program runs in it.

DO NOT double-click demoserver.exe directly. It will start, and it will look
fine, and the results page will stay empty forever. Without the API key in
its environment it invents a random one, the agent's uploads all come back
401, and its first line says so:

      WARN  no ALUMIA_UPLOAD_API_KEY set, generated one for this run

The .bat file sets that key for you. The value in it must match api_key in
alumia.toml. Both say "demo".


------------------------------------------------------------------------------
 STEP 6 - OPEN THE TWO PAGES IN A BROWSER
------------------------------------------------------------------------------

Open your browser (Edge or Chrome, either is fine) and type these into the
address bar. They are not web sites - they are served by the programs you
just started on this laptop.

  THE RESULTS PAGE - what the public would see

      http://127.0.0.1:8099/

  Leaderboard with a split at every mat, a live "Just now" feed down the
  right-hand side, and a search box that takes a name, a bib or a chip
  number. The arrows at the bottom of the table page through the whole
  field, 50 at a time.

  THE AGENT STATUS PAGE - what the timing operator would see

      http://127.0.0.1:8090/

  One word, large, and a line saying what it means. This page only answers
  on this laptop, on purpose: it is the operator's view and it stays here.

  THE PRESENTER CONTROL - for staging a failure

      http://127.0.0.1:8099/control

  One button. Not linked from the results page, so nobody watching will
  find it.

FROM ANOTHER MACHINE OR A PHONE, replace 127.0.0.1 with this laptop's IP
address from Step 1:

      http://192.168.100.11:8099/           (the results page)
      http://192.168.100.11:8099/control    (the presenter control)

The agent status page cannot be reached that way, by design.

Put the two pages side by side. The whole demonstration is in the moment
they disagree.


------------------------------------------------------------------------------
 STEP 7 - SEND A RACE FROM THE MAC
------------------------------------------------------------------------------

On the Mac, first check the path is open:

      nc -vz 192.168.100.11 5000

"succeeded" means go. "Connection refused" means the agent is not running.
A long pause and then a timeout means the firewall rule did not take.

Then play the race:

      bin/fakefeed -addr 192.168.100.11:5000 -runners 400 -length 8m -claim 4h -mats START,5KM,10KM,HALF,30KM,FINISH -seed 2026

That is one command, all on one line. It takes 8 minutes of real time and
the times it reports look like a 4-hour marathon. The first runners appear
on the board after about 80 seconds.


------------------------------------------------------------------------------
 WHAT THE STATUS PAGE CAN SAY
------------------------------------------------------------------------------

  OK        Passings are arriving and reaching the server.
            Nothing to do.

  HOLDING   Passings are arriving and being stored, but not getting to the
            server. THEY ARE SAFE ON THIS MACHINE. The race is not affected,
            and everything will go the moment the connection comes back.
            This is the state a venue with bad internet is in all day.

  SILENT    Nothing has arrived for five minutes. Normal before the start
            and between waves. During a race, check the exporter.

  FAILING   Passings are arriving and cannot be stored. THIS IS THE ONLY ONE
            THAT LOSES DATA. Usually a full or unwritable disk. Timing &
            Scoring is holding what it has not had acknowledged, so fixing
            the disk recovers it.

Three other rows on that page are worth knowing:

  Already held    These passings were already in the outbox. The agent is
                  right and nothing will be sent - see "the board stays
                  empty" below.

  Stuck, needs    Passings the server refused and that will not be retried.
  a person        Normally zero and it should stay zero. Anything here has
                  been kept, not thrown away, but a human has to decide what
                  to do with it.

  Delivery lag    On the RESULTS page, not this one. How late the most
                  delayed recent passing was in reaching the server. Blank
                  normally; it appears after an outage.


------------------------------------------------------------------------------
 SHOWING THE FAILURE - THE PART WORTH DEMONSTRATING
------------------------------------------------------------------------------

  1. Let the race run for a minute. Both pages look healthy. Boring is the
     point - it is the baseline.

  2. On your phone, open the presenter control and press the button.
     Say what you are doing: this is the venue's internet going down in the
     middle of a race.

  3. Wait a minute.

     The results page stops moving.
     The status page turns to HOLDING and says the passings are safe.
     "Waiting to be sent" climbs - those are runners crossing mats with
     nowhere to send them.

     THIS IS THE PRODUCT. Everything else is a results page.

  4. Press the button again to restore it.

     The whole backlog lands at once. "Waiting to be sent" drops to zero.
     The results page fills in. A "delivery lag" figure appears in the
     header and orange badges appear down the live feed showing how late
     each passing was.

     Nothing is missing and nothing is duplicated - a passing is written
     to disk before it is acknowledged, and it is named by its own content,
     so sending it twice is the same row.

  5. Optional, and the strongest one for a technical audience: stop the
     service outright in the middle of the race and start it again.

         alumia-relay-agent.exe service stop
         alumia-relay-agent.exe service start

     It picks up exactly where it left off.


------------------------------------------------------------------------------
 BETWEEN RUNS - IMPORTANT
------------------------------------------------------------------------------

DELETE THE OUTBOX before running the same race again, with the service
stopped:

      alumia-relay-agent.exe service stop
      del C:\Alumia\outbox.db C:\Alumia\outbox.db-shm C:\Alumia\outbox.db-wal
      alumia-relay-agent.exe service start

Those three files are one database. If you skip this, the second run stores
nothing and sends nothing - the same race produces identical passings, the
agent already has them and has already delivered them, and the board stays
empty while every page reports healthy. The status page will show an
"Already held" row, which is the symptom.

The demo server keeps nothing, so restarting it always gives you an empty
board. The agent's outbox is on disk and does not forget.


------------------------------------------------------------------------------
 STOPPING AND REMOVING
------------------------------------------------------------------------------

  Stop the demo server        close its window, or press Ctrl+C in it
  Stop the agent              alumia-relay-agent.exe service stop
  Remove the service          alumia-relay-agent.exe service remove

In that order. Removing leaves outbox.db and relay.log behind; delete the
C:\Alumia folder when you are finished with it.

To remove the firewall rules:

      netsh advfirewall firewall delete rule name="Alumia passings"
      netsh advfirewall firewall delete rule name="Alumia page"


------------------------------------------------------------------------------
 IF SOMETHING IS WRONG
------------------------------------------------------------------------------

A window flashes and disappears
      That is alumia-relay-agent.exe double-clicked. With no arguments it
      prints its usage and exits. It is driven from a Command Prompt or by
      Windows itself, never by double-clicking.

The service will not start
      Open Event Viewer (Windows key, type "Event Viewer"), go to Windows
      Logs -> Application, and look for the source AlumiaRelayAgent. The
      whole reason is in one entry. Usually the configuration path or the
      API key.

The results page will not open
      Check the run-demoserver.bat window is still open. If it closed, an
      error is the reason and the window kept it - run the .bat again and
      read it.

Status page says HOLDING and stays there
      The agent cannot reach the demo server. Check the run-demoserver.bat
      window is still running. If the status page mentions 401, the two API
      keys disagree: the one in run-demoserver.bat and the api_key line in
      alumia.toml must match.

The board stays empty but passings are arriving
      Look for "Already held" on the status page. If it is climbing, you are
      replaying a race the outbox already has. See BETWEEN RUNS above.

Nothing connects from the Mac
      From the Mac:      nc -vz <this laptop's ip> 5000
      From this laptop:  netstat -an | findstr 5000
      A timeout is the firewall. A refusal is the agent not running.

The page looks wrong after replacing demoserver.exe
      The browser keeps the page it loaded. Press Ctrl+F5 to force a reload.


------------------------------------------------------------------------------
 WHAT THIS DEMONSTRATION DOES NOT PROVE
------------------------------------------------------------------------------

Worth saying out loud before anybody asks.

  * No MYLAPS hardware is involved. The race comes from a program written
    from the vendor's protocol manual. It speaks the real V2 format, but the
    first real exporter is still the first real exporter.

  * demoserver.exe is a stand-in, not the Alumia web server. It accepts what
    the agent sends and keeps it in memory. What the real server does with a
    payload is its own business, and the two have never met.

  * There is no real credential and no internet between the halves.

What it DOES prove is the hard part: passings arrive, they are on disk
before they are acknowledged, they survive the server disappearing and the
process being killed, and afterwards the two sides can be checked against
each other by identity rather than by counting. That has been run for four
hours unattended with faults injected on both sides, and the sets matched
exactly.

==============================================================================
