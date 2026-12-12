# Abhyas NEC

An independent, English-language Android study app for the Nepal Engineering Council Computer Engineering registration examination (ACtE). Android 8.0 or later. No internet permission, login, ads, backend or runtime AI. The app stores progress privately on the phone. System cloud backup is disabled.

## Install and study

Download **Abhyas-NEC.apk** from the [Android release](https://github.com/unikdahal/poc/releases/tag/nec-android-v1.0) or extract the APK from the **Abhyas-NEC-Android** artifact in a successful [branch workflow](https://github.com/unikdahal/poc/actions/workflows/android.yml?query=branch%3Anec-android-preparation). Open it on your Android device. Android may ask to allow installation from the specific app that opened it. The release also supplies SHA256SUMS for integrity checks.

1. On **Today**, read today’s lessons, then take the 12-question set. The 23-day plan runs 12 December 2026 through 3 January 2027 by the phone’s local calendar. Select any day manually to study ahead or catch up.
2. On **Topics**, choose a section and open a four-question lesson. Try to predict each answer. Choose **Teach me** if you have no starting point, or mark an uncertain choice before checking. Read the reason for every alternative and write a one-sentence memory cue.
3. For breaks, try **5 quick MCQs**. In **Settings**, turn on **Recall first** to hide choices until you have tried to retrieve the concept. Practice and timed papers have separate saved positions.
4. Use **Review** to work through due questions, mistakes, saved questions, notes or a specific problem type. The formula notebook pairs each worked method with a fresh example when available.
5. Set aside two hours for each full paper. Flag uncertainties. Use the grid to revisit gaps before submitting. Closing the app leaves the clock running. Expired papers are graded on return. Review the chapter breakdown and retry errors. Aim for repeated 80–90+ scores on different papers. Scores on familiar material may overstate readiness.

Days 1–15 introduce four subsections per day. The remaining eight days alternate weak-area revision, tracing, numerical work, three mocks and lighter final recall. Daily sets are an entry point. Repeat them for breadth, and use the full lesson lists for systematic study.

**Back up before uninstalling.** Settings → Export backup writes plain JSON to a location you choose. Keep it private. Restore replaces current progress after confirmation. The release variant is non-debuggable and signed using the GitHub runner’s generated debug certificate. Different CI runs can have different keys. Android may require uninstalling the old APK before installing a new one. Export first and restore afterwards.

## Exam evidence

- The [NEC ACtE notice](https://nec.gov.np/notices/69203786a4b9137ecf1c4d38) links the [six-page syllabus](https://nec.gov.np/uploads/Syllabus-Registration/1763716654201_Syllabus%20Computer%20Engineering.pdf) and [official model paper](https://nec.gov.np/uploads/Model%20Question%20Registration/1763714765897_Model%20question%20of%20Computer%20Engineering.pdf). The syllabus defines ten chapters and sixty numbered subsections. We use their decimal numbers because the printed alphanumeric codes include inconsistencies.
- The model has **100 four-choice questions, one mark each**. Our reading of the sample places one in each subsection first and the remaining forty in chapters 1–9. That gives 10, 10, 11, 10, 11, 11, 10, 10, 11, 6 by chapter. The boundaries reflect the subject matter of the sample. NEC does not specify a binding quota in that PDF.
- [Independent exam notes](https://github.com/Rakeshtolangi/NEC-engineering-professor-skill#readme) describe a different equal split, a two-hour duration and 50% pass mark. [Engineering Nepal](https://www.engineeringnepal.com.np/2026/10/nec-license-exam-syllabus-2082-all-41.html) cautions against carrying old rules forward. Both simulated layouts use 120 minutes, one point per correct response and zero otherwise. The balanced layout gives ten questions per chapter. Treat timing, pass threshold, penalties and final weighting as assumptions. Verify the latest [NEC notices](https://nec.gov.np/notices) and your admit card.
- The [15th examination notice](https://nec.gov.np/notices/6aed90ac23e6adb5dfcb61f3) gives a start date of 2083 Poush 20. Confirm your individual slot and venue separately. The roadmap ends the previous day.
- The app uses original questions. Analysis of the official sample informed topics, short stems and four-way comparisons. No authenticated archive of administered computer papers was located in the reviewed notices. Unverified memory-based answer keys are excluded. This bank covers every numbered subsection at differing depths. It is neither an NEC product nor an exhaustive list of possible questions.

### Additional references

The professional practice cards draw on the [NEC Act and regulations](https://nec.gov.np/page/act-regulations), particularly the Act as amended in 2079, sections 14–16, 21 and 21A, the regulations through the third amendment, Rule 18, and the published fourth amendment dated 2082. [Nepal IRD](https://ird.gov.np/) lists the income tax and VAT instruments. Tax questions teach concepts and avoid relying on changing rates. Use current official text for any legal decision.

Network references include the IETF specifications for [IPv6](https://www.rfc-editor.org/rfc/rfc8200), [TCP](https://www.rfc-editor.org/rfc/rfc9293), [TLS](https://www.rfc-editor.org/rfc/rfc8446), [IPsec](https://www.rfc-editor.org/rfc/rfc4301) and [OpenPGP](https://www.rfc-editor.org/rfc/rfc9580).

### Learning design

[Roediger and Karpicke](https://europepmc.org/article/MED/16507066) studied retrieval and delayed retention. [Cepeda et al.](https://europepmc.org/article/MED/16719566) examined distributed practice. [Anki’s study controls](https://docs.ankiweb.net/studying.html) informed the distinction between a guess and a confident recall. [NECPrep](https://github.com/SamirWagle/NECPrep) illustrates topic sessions, timed drafts and bank-quality pitfalls. No third-party question bank is bundled.

The exact intervals are a short-plan heuristic. Misses return after ten minutes, uncertain correct answers after one hour, and confident answers after 1, 3, 7, 14 and 21 days. Early repetitions do not advance an established streak. Mock flags count as uncertainty for review without changing the mark. Topic ranking smooths accuracy using one prior hit and one prior miss, then discounts topics with unresolved mistakes. The quick set mixes overdue, weak and fresh work. The app shows observations instead of predicting an exam score.

## Engineering and validation

The branch has an independent root. Native Kotlin views target API 35 with minimum API 26. The GitHub Actions workflow pins Java 17 and Gradle 8.10.2. **All builds, tests, rendering and APK generation run in GitHub Actions.** No local compilation or emulator is required.

The numbered content files hold contrast sets. Each group contains a primer plus four independently answerable prompts. An alternative’s rationale explains its real use. Worked questions encode a solution and three specific mistakes. Each family has a stable identity and variants share a family, so no mock repeats a calculation family. Preserve existing topic, group and variant order when editing content to keep progress IDs stable.

CI validates unique stems, answer choices including numeric equivalence, explanations, coverage and mock composition. It also tests grading, review timing, selected worked keys, state serialization and native screens with Robolectric. The validation artifact includes a per-topic coverage report, lint, test results and phone renders. Structural and arithmetic tests cannot certify every explanation. No claim of physical phone testing or third-party academic review is made.
