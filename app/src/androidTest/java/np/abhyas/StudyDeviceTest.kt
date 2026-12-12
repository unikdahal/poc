package np.abhyas

import android.os.SystemClock
import android.view.View
import android.view.ViewGroup
import android.widget.TextView
import androidx.test.core.app.ActivityScenario
import androidx.test.espresso.Espresso.onView
import androidx.test.espresso.action.ViewActions.*
import androidx.test.espresso.assertion.ViewAssertions.matches
import androidx.test.espresso.matcher.ViewMatchers.*
import androidx.test.ext.junit.runners.AndroidJUnit4
import org.hamcrest.Matchers.containsString
import org.junit.Assert.*
import org.junit.Test
import org.junit.runner.RunWith

@RunWith(AndroidJUnit4::class)
class StudyDeviceTest {
    // The bank is loaded from the installed application on a worker thread.
    private fun waitForScreen(scenario:ActivityScenario<MainActivity>,label:String) {
        var lastBounds="missing"
        fun visible(v:View):Boolean {
            val r=android.graphics.Rect()
            val shown=v.getGlobalVisibleRect(r)
            lastBounds="view ${v.width} × ${v.height}, visible $r, root ${v.rootView.width} × ${v.rootView.height}"
            return v.isLaidOut && v.isShown && v.hasWindowFocus() && v.width>0 && v.height>0 &&
                shown && r.width()*r.height()>=v.width*v.height*0.9
        }
        fun has(v:View):Boolean=when(v) {
            is TextView -> v.text.toString().contains(label) && visible(v)
            is ViewGroup -> (0 until v.childCount).any{has(v.getChildAt(it))}
            else -> false
        }
        val limit=SystemClock.elapsedRealtime()+20000
        while(SystemClock.elapsedRealtime()<limit) {
            var ready=false
            scenario.onActivity{ready=has(it.window.decorView)}
            if(ready)return
            SystemClock.sleep(100)
        }
        fail("Timed out waiting for $label, $lastBounds")
    }

    @Test fun learnRecreateAndResume() {
        ActivityScenario.launch(MainActivity::class.java).use { scenario->
            waitForScreen(scenario,"5 quick MCQs")
            onView(withText("5 quick MCQs")).perform(click())
            waitForScreen(scenario,"Teach me")
            onView(withText(containsString("Teach me"))).perform(click())
            waitForScreen(scenario,"Next question")
            onView(withText(containsString("Next question"))).perform(click())
            scenario.recreate()
            waitForScreen(scenario,"2 / 5")
            onView(withText("2 / 5")).check(matches(isDisplayed()))
            waitForScreen(scenario,"Exit")
            onView(withText(containsString("Exit"))).perform(click())
            waitForScreen(scenario,"Continue  ·  Quick five")
            onView(withText(containsString("Continue  ·  Quick five"))).check(matches(isDisplayed()))
        }
        ActivityScenario.launch(MainActivity::class.java).use { fresh->
            waitForScreen(fresh,"Continue  ·  Quick five")
            onView(withText(containsString("Continue  ·  Quick five"))).perform(click())
            waitForScreen(fresh,"2 / 5")
            onView(withText("2 / 5")).check(matches(isDisplayed()))
            onView(withContentDescription("Open scratchpad")).perform(click())
            onView(withText("Scratchpad")).check(matches(isDisplayed()))
            androidx.test.espresso.Espresso.pressBack()
            waitForScreen(fresh,"Get a hint")
            onView(withText("Get a hint")).perform(click())
            waitForScreen(fresh,"Hint used")
            onView(withText("Hint used")).check(matches(isDisplayed()))
        }
    }
}
