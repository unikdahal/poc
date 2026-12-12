# Preparing Abhyas NEC for Google Play

Version 1.0 is a personal Android release. No Play Console submission or review has taken place.

## Draft listing

**Abhyas NEC**

Study Computer Engineering for NEC with offline MCQs, explanations and mocks.

Learn one concept on a short break or set aside time for a complete practice paper. Start with a guided case, check each answer and see where the other options would apply. Work through numerical examples, trace code and draw on a scratchpad. Review missed questions after a delay and track how often you recall a method without help.

Choose chapters, question types and set length. Use a 23-day study plan, diagnostic quiz or 100-question practice paper. Answers, memory cues and progress stay on your phone. Export a private backup whenever you choose.

This independent study aid has no affiliation with Nepal Engineering Council. The questions are original. Check official NEC instructions for the rules of your examination.

## Before any public release

- Verify availability and ownership of the application ID, the store name and developer contact information. Review the bank with a Computer Engineering instructor and check the current NEC syllabus and notices. Review rights to all content and branding.
- Use the signed AAB from the same tested commit. Review [Play App Signing](https://developer.android.com/studio/publish/app-signing) before enrollment. A Play signing key different from the personal APK certificate prevents an in-place update. Export study data first if changing keys. Keep the upload keystore and its password backed up securely outside this repository. Maintain increasing version codes.
- Check [current SDK rules](https://developer.android.com/google/play/requirements/target-sdk). This build targets API 36. Test the release on physical devices, including a small screen and a large font setting. Verify TalkBack order, an interrupted timed paper, offline startup, file export and restore, and updates signed with the intended key.
- Prepare store artwork, a high-resolution icon and accurate screenshots of the final app. Complete content rating, audience, ads, app access, government affiliation declarations if applicable, and Data safety from the actual distributed build and SDKs.
- Publish a public, stable, readable [privacy policy](PRIVACY.md) with the final developer identity and working contact channel. Check [Google Play user data guidance](https://support.google.com/googleplay/android-developer/answer/10144311?hl=en) and provide the policy URL in Console.
- Use internal testing and the pre-launch report before wider rollout. Check the [personal account testing rules](https://support.google.com/googleplay/android-developer/answer/14151465?hl=en). Where applicable, maintain at least 12 opted-in testers for 14 consecutive days and apply for production access.
