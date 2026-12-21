# Abhyas NEC

An independent, English-language Android study app for the Nepal Engineering Council Computer Engineering registration examination (ACtE). Android 8.0 or later. No internet permission, login, ads, backend or runtime AI. The app stores progress privately on the phone. System cloud backup is disabled.

## Install 1.0

For the 15-day plan, download **Abhyas-NEC-Android** from the latest successful [Android workflow run on this branch](https://github.com/unikdahal/poc/actions/workflows/android.yml?query=branch%3Anec-android-preparation) and extract **Abhyas-NEC.apk**. The [older 1.0 release](https://github.com/unikdahal/poc/releases/tag/abhyas-1.0-ui) uses the previous calendar. Open it on your Android phone. If prompted, allow installation from the specific app that opened the download. The artifact includes SHA256SUMS. The AAB is a publishing package. Install the APK for personal use.

This edition keeps version 1.0 and the application ID `np.abhyas.study`. You can install it over the earlier signed 1.0 build. A fresh installation starts empty. A dedicated signing certificate allows updates from this build pipeline. Keep a private backup of your progress before uninstalling or changing distribution channels. **Today → Settings → Export backup** saves readable JSON. Restore verifies the format, checksum and question references before asking to replace local data. See the [privacy policy](PRIVACY.md).

## Finding your way around

- **Today** keeps your unfinished set near the top. Tap **15-day plan** to pick a day. The three shortcuts cover quick practice, flash recall and either due questions or custom sets.
- **Topics** includes a live offline search across concepts, explanations, formulas, saved notes and IDs. Try `Thevenin` or `7.2`.
- **Review** recommends the oldest due questions first. **Schedule** shows upcoming recalls. Tap the alternatives below a checked answer to compare when each would fit.
- **Mocks** keeps the timer and navigation accessible as you scroll. After submission, filter the answer review by uncertainty, blanks or chapter and move between explanations.
- **Progress** lets you tap a day to inspect its results. The settings icon on Today opens appearance, timer, goals, privacy and backups.

Headings use the bundled Montserrat family. Its [SIL Open Font License](app/src/main/assets/licenses/Montserrat-OFL.txt) is included in the app.

## Study from day one

1. Start with **Today → Study 6 worked examples**. Predict the answer before tapping **Show reasoning**. Read the warning about the common mistake, then try the challenge or move on. Reading an example leaves your score unchanged. For a longer lesson, open **Today → Today’s lessons → 1.1 Circuits and materials**. Read the case, predict the voltage drop and then try the change to the circuit. Work through **Learn these four** to distinguish easily confused concepts. Choose **Teach me** if the question is unfamiliar. After checking, read when each alternative would fit and write a short cue in your own words.
2. Use **Start 18 questions** to practise three rounds across the six sections. On a fresh chapter, two rounds of selected concepts lead into six application challenges. If you already tried some challenges, the set also draws on your due reviews, cases and fresh problems. Then choose **12 follow-up questions** for a case and a second question in each section. The default daily goal counts 30 attempts, including reviews. **Continue coverage** helps you catch up on untouched sections. Use **Progress → Coverage** for extra practice on untried methods.
3. During short breaks, try **5 quick MCQs** or **Flash recall**. Use a hint or mark an uncertain choice to schedule it sooner. Long-press an answer to cross it out. Use **Field notes** to see the rule and the worked calculation in stages before applying it to another example.
4. In **Review**, repair misses, revisit notes or build a set by chapter, pool, size and question type. In **Progress**, check first attempts, delayed recall, common mistake tags and weak sections. Scores on familiar questions can overstate readiness.
5. Start a **20-question diagnostic** when you have 24 minutes. Reserve two hours by default for a full mock. Flag uncertain choices, revisit blanks from the grid and review errors after submitting. The clock keeps running when you leave. Papers that expire while the app is closed are graded on return. Full paper scores have a separate history and a configurable target.

## 15-day roadmap for 70–75 marks

The plan runs from **21 December 2026 to 4 January 2027** in local time. Full mocks count as on target from **70/100**, with **75** as a stretch goal. The diagnostic and untimed practice do not count toward this score. Check the latest paper and the average of up to three full papers in Progress.

| Days | Dates | Study task |
| --- | --- | --- |
| 1–5 | Dec 21–25 | One chapter each day in order, from electrical and electronics through networks. Try the diagnostic on day 1 if you have 24 minutes. |
| 6–10 | Dec 26–30 | Continue through computation, algorithms and systems, software engineering, AI and professional practice. Check for gaps across all 60 sections. |
| 11 | Dec 31 | Take the 100-question model paper under timed conditions. Flag guesses. Reserve the final 12 minutes of a two-hour paper for flags and blanks. |
| 12 | Jan 1 | Open **Review priority sections** for examples from up to six sections, ranked by marks lost including blanks, then uncertainty. Try the 12-question repair set and explain the rule behind each miss. |
| 13 | Jan 2 | Take a timed balanced mock. Compare it to the target and review the sections that cost you marks. |
| 14 | Jan 3 | Review the latest mock, then practise four calculations, four code traces and four diagrams. |
| 15 | Jan 4 | Use **Recall without options** for one example per chapter with attempted challenges, prioritizing unresolved ones. Allow up to 15 minutes for familiar formulas and cues. Check your exam arrangements and rest. |

Change the start date or target in **Today → Settings**, or open any day manually. Upgrading or restoring an older backup replaces the old default start (12 December 2026) and goal (85) while keeping other dates, goals, answers, notes and mock history.

## What is included

The bank spans 60 numbered sections. It contains **1,556 questions in 914 families**. The 656 concept prompts come from 164 four-way lessons. Another 120 prompts form 60 paired application cases. The 78 worked methods supply 512 numerical, 128 code and 80 diagram questions with different inputs. Each section also has a [worked example and a separate challenge](content/workshops.txt). The 60 scored challenges are original practice material. Every question has four answers with explanations. Variants count once toward method coverage. A full paper draws at most one variant per method and one question per linked case.

## Exam evidence

- The [NEC ACtE notice](https://nec.gov.np/notices/69203786a4b9137ecf1c4d38) links the [six-page syllabus](https://nec.gov.np/uploads/Syllabus-Registration/1763716654201_Syllabus%20Computer%20Engineering.pdf) and [official model paper](https://nec.gov.np/uploads/Model%20Question%20Registration/1763714765897_Model%20question%20of%20Computer%20Engineering.pdf). The syllabus defines ten chapters and sixty numbered subsections. We use their decimal numbers because the printed alphanumeric codes include inconsistencies.
- The model has **100 four-choice questions, one mark each**. Our reading of the sample places one in each subsection first and the remaining forty in chapters 1–9. That gives 10, 10, 11, 10, 11, 11, 10, 10, 11, 6 by chapter. The boundaries reflect the subject matter of the sample. NEC does not specify a binding quota in that PDF.
- [Independent exam notes](https://github.com/Rakeshtolangi/NEC-engineering-professor-skill#readme) describe a different equal split, a two-hour duration and 50% pass mark. [Engineering Nepal](https://www.engineeringnepal.com.np/2026/10/nec-license-exam-syllabus-2082-all-41.html) cautions against carrying old rules forward. Both simulated layouts use 120 minutes, one point per correct response and zero otherwise. The balanced layout gives ten questions per chapter. Treat timing, pass threshold, penalties and final weighting as assumptions. Verify the latest [NEC notices](https://nec.gov.np/notices) and your admit card.
- The [15th examination notice](https://nec.gov.np/notices/6aed90ac23e6adb5dfcb61f3) gives a start date of 2083 Poush 20. Confirm your individual slot and venue separately. The last day of this plan is reserved for optional light recall in case your exam is that day.
- The app uses original questions. Analysis of the official sample informed topics, short stems and four-way comparisons. No authenticated archive of administered computer papers was located in the reviewed notices. Unverified memory-based answer keys are excluded. This bank covers every numbered subsection at differing depths. It is neither an NEC product nor an exhaustive list of possible questions.

### Additional references

The professional practice cards draw on the [NEC Act and regulations](https://nec.gov.np/page/act-regulations), particularly the Act as amended in 2079, sections 14–16, 21 and 21A, the regulations through the third amendment, Rule 18, and the published fourth amendment dated 2082. [Nepal IRD](https://ird.gov.np/) lists the income tax and VAT instruments. Tax questions teach concepts and avoid relying on changing rates. Use current official text for any legal decision.

Network references include the IETF specifications for [IPv6](https://www.rfc-editor.org/rfc/rfc8200), [TCP](https://www.rfc-editor.org/rfc/rfc9293), [TLS](https://www.rfc-editor.org/rfc/rfc8446), [IPsec](https://www.rfc-editor.org/rfc/rfc4301) and [OpenPGP](https://www.rfc-editor.org/rfc/rfc9580).

### Learning design

[Roediger and Karpicke](https://europepmc.org/article/MED/16507066) studied retrieval and delayed retention. [Cepeda et al.](https://europepmc.org/article/MED/16719566) examined distributed practice. [Anki’s study controls](https://docs.ankiweb.net/studying.html) informed the distinction between a guess and a confident recall. [NECPrep](https://github.com/SamirWagle/NECPrep) illustrates topic sessions, timed drafts and bank-quality pitfalls. No third-party question bank is bundled.

The exact intervals are a short-plan heuristic. Misses return after ten minutes, uncertain correct answers after one hour, and confident answers after 1, 3, 7, 14 and 21 days. Early repetitions do not advance an established streak. Mock flags count as uncertainty for review without changing the mark. Topic ranking smooths accuracy using one prior hit and one prior miss, then discounts topics with unresolved mistakes. The quick set mixes overdue, weak and fresh work. The app shows observations instead of predicting an exam score.

## Engineering and validation

This branch has its own Git root. The Android app uses Kotlin views and targets API 36 with minimum API 26. The [workflow](.github/workflows/android.yml) uses Java 21 and Gradle 8.11.1 with Java 17 bytecode. Builds, testing, phone renders and packaging run on GitHub Actions. Push to the dedicated branch to run the pipeline.

Each ten-line block in `content/workshops.txt` begins with a section number, example title and two exact concept names from that section. The next three lines give a prediction prompt, reasoning and common error. The remaining lines give the separate challenge, hint and four answer/explanation pairs, correct first. The generator resolves the concept names to stable question IDs and validates coverage.

The numbered content files hold contrast lessons. Each row includes a prompt, the correct term and reasoning. A distractor also shows a question it would answer correctly. See [guides](content/guides.txt), [worked problems](content/worked.py) and [additional calculations](content/lab.py) for other question formats. Progress references stable IDs based on file and variant order.

The validation artifact includes the coverage report, release lint, test results and Robolectric phone renders. Checks cover unique prompts and choices, explanation presence, mock composition, scheduling, persistence, backup rejection, representative worked keys and all variants of the 24 additional methods. A separate Android emulator job tests interaction and restored sessions. These checks cannot certify every explanation. A subject expert should review the bank before broad distribution.

Only the isolated signing job receives the protected environment credentials. It checks APK alignment, the certificate fingerprint, the target SDK, absence of internet permission and the bundle signature. The **Abhyas-NEC-Android** artifact includes the APK, Android App Bundle and checksums. The expected APK signing certificate SHA-256 is `6718979154e096d424260264fee17fa4c496dcb644a544e93e7041cdb7aa496e`.

See the [publication checklist](PLAY.md) before distributing through Google Play.
