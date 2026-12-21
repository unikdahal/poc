package np.abhyas

import android.graphics.Bitmap
import android.graphics.Canvas
import android.os.Looper
import android.view.View
import android.view.ViewGroup
import android.widget.TextView
import java.io.File
import java.io.FileOutputStream
import org.junit.Assert.*
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.Robolectric
import org.robolectric.RobolectricTestRunner
import org.robolectric.Shadows.shadowOf
import org.robolectric.annotation.Config
import org.robolectric.annotation.GraphicsMode

@RunWith(RobolectricTestRunner::class)
@Config(sdk=[36],qualifiers="w390dp-h844dp-xhdpi")
@GraphicsMode(GraphicsMode.Mode.NATIVE)
class ScreenTest {
    private fun views(v:View):List<View> = if(v is ViewGroup)
        listOf(v)+(0 until v.childCount).flatMap {views(v.getChildAt(it))} else listOf(v)
    private fun screen(a:MainActivity,name:String,width:Int=390,height:Int=790) {
        val w=a.dp(width);val h=a.dp(height)
        val layout=a.root
        layout.measure(View.MeasureSpec.makeMeasureSpec(w,View.MeasureSpec.EXACTLY),
            View.MeasureSpec.makeMeasureSpec(h,View.MeasureSpec.EXACTLY))
        layout.layout(0,0,w,h)
        assertTrue(a.scroll.height>a.dp(if(width<360)350 else 450))
        views(a.foot).filterIsInstance<TextView>().filter{it.isClickable}.forEach{
            assertTrue("Footer control clipped in $name: ${it.text}",it.height>=a.dp(48) && it.bottom<=(it.parent as View).height)
        }
        val b=Bitmap.createBitmap(w,h,Bitmap.Config.ARGB_8888)
        layout.draw(Canvas(b))
        val dir=File("build/reports/screens").apply {mkdirs()}
        FileOutputStream(File(dir,"$name.png")).use{b.compress(Bitmap.CompressFormat.PNG,100,it)}
        b.recycle()
    }
    @Test fun phone() {
        val controller=Robolectric.buildActivity(MainActivity::class.java).setup()
        val a=controller.get()
        fun text(s:String)=views(a.root).filterIsInstance<TextView>().find{it.text.toString().contains(s)}
        fun click(s:String) {
            val matches=views(a.root).filterIsInstance<TextView>().filter{it.text.contains(s)}
                .sortedBy{it.text.toString()!=s}
            val control=matches.firstNotNullOfOrNull{ candidate->
                generateSequence<View>(candidate){it.parent as? View}.firstOrNull{it.isClickable}
            }
            assertTrue(checkNotNull(control){"No interactive control for $s"}.performClick())
        }
        for(i in 1..300) {
            shadowOf(Looper.getMainLooper()).idle()
            if(text("5 quick MCQs")!=null)break
            Thread.sleep(25)
        }
        a.p.startDate=a.today.toEpochDay()
        a.mainTab(0)
        screen(a,"today")
        fun aboveFold(label:String) {
            val point=IntArray(2)
            val v=checkNotNull(text(label))
            v.getLocationInWindow(point)
            assertTrue("$label clipped by parent",v.top>=0 && v.bottom<=(v.parent as View).height)
            assertTrue("$label should be visible", v.width>a.dp(80) && point[1]>=0 && point[1]+v.height<=a.scroll.height)
        }
        aboveFold("Abhyas")
        aboveFold("Start 18 questions")
        aboveFold("5 quick MCQs")
        assertNotNull(text("Target 70–75"))
        click("Study 6 worked examples")
        assertNotNull(text("A loaded voltage divider"))
        assertNull(text("Watch for this"))
        click("Show reasoning");screen(a,"worked-reasoning")
        assertNotNull(text("Watch for this"))
        click("Next example")
        assertNull(text("Watch for this"))
        assertTrue(a.p.records.isEmpty())
        click("Show reasoning");click("Try the challenge")
        assertEquals("1.2-challenge-0",a.p.practice!!.id)
        a.p.practice=null
        a.mainTab(0)
        click("15-day plan");screen(a,"plan")
        click("11");screen(a,"plan-mock")
        assertNotNull(text("Model layout"))
        click("13");assertNotNull(text("Balanced mock"))
        click("15");click("Open field notes")
        assertNotNull(text("Quick reference"))
        a.back()
        click("10");click("Start 18 questions")
        val core=a.p.practice!!.ids
        assertEquals(18,core.size)
        assertEquals(6,core.count{a.study.byId.getValue(it).kind=="Challenge"})
        assertTrue(core.all{a.study.byId.getValue(it).chapter==10})
        a.p.practice=null
        a.back()
        a.back()
        click("Continue coverage");screen(a,"coverage")
        click("Next 10 new methods")
        assertEquals(10,a.p.practice!!.ids.distinct().size)
        a.p.practice=null
        a.mainTab(0)
        click("Build a practice set");click("Electrical & electronics");screen(a,"builder")
        click("Start 10 questions")
        assertTrue(a.p.practice!!.ids.all{a.study.byId.getValue(it).chapter==1})
        a.p.practice=null
        a.mainTab(0)
        click("Flash recall")
        click("Turn card over");screen(a,"recall")
        click("Recalled")
        assertTrue(a.p.records.getValue(a.p.practice!!.id).firstHit)
        a.p.practice=null
        a.mainTab(0)
        click("Field notes");click("Electrical & electronics")
        click("In series the same current")
        click("Show the rule");click("Reveal solution");screen(a,"example")
        click("Try new values")
        assertEquals("1.1-series",a.study.byId.getValue(a.p.practice!!.id).family)
        click("Get a hint");click("A");screen(a,"selected");click("Check answer")
        assertTrue(a.p.practice!!.id in a.p.practice!!.unsure)
        a.p.practice=null
        a.mainTab(0)
        click("Topics");screen(a,"topics")
        assertEquals(a.index.find("Thevenin",a.p.notes),a.index.find("Thévenin",a.p.notes))
        assertTrue(a.index.find("Thevenin",a.p.notes).second.isNotEmpty())
        assertTrue(a.index.find("7.2",a.p.notes).second.all{ it.topic=="7.2" })
        click("Electrical & electronics")
        click("Circuits and materials");screen(a,"primer")
        click("Predict & apply");screen(a,"case")
        assertEquals(2,a.p.practice!!.ids.size)
        a.p.practice=null
        a.back()
        click("Learn these four");screen(a,"practice")
        click("Teach me");screen(a,"feedback")
        click("Exit")
        click("Review");screen(a,"review")
        a.mainTab(4);screen(a,"progress")
        click("Mocks");screen(a,"mocks")
        val s=a.study.mock(modelSplit,System.currentTimeMillis())
        a.study.p.exam=s
        click("Mocks");click("Resume")
        click("A")
        assertEquals(1,s.picks.size)
        assertNull(text("WHY THE OTHERS"))
        click("Flag");click("Grid");screen(a,"grid")
        a.back()
        click("Next")
        assertEquals(1,s.index)
        assertTrue(s.ids.first() in s.flags)
        assertEquals(1,s.picks.size)
        // The activity must grade a timed-out paper when returning from background.
        controller.pause()
        a.study.p.exam=s.copy(end=System.currentTimeMillis()-1)
        controller.resume()
        assertNull(a.study.p.exam)
        assertEquals(1,a.study.p.mocks.size)
        assertNotNull(text("99 blank"))
        screen(a,"result")
        click("Blanks  ·");screen(a,"blanks")
        click("Q2   Blank");screen(a,"inspect")
        click("Next")
        assertNotNull(text("2 / 99"))
        a.back();a.back()
        a.back()
        click("Today");checkNotNull(views(a.root).find{it.contentDescription=="Settings"}).performClick();click("Dark theme")
        a.back()
        screen(a,"dark")
        a.p.large=true
        a.p.startDate=a.today.minusDays(1).toEpochDay()
        a.mainTab(0)
        screen(a,"compact-day",320,640)
        a.p.practice=null
        a.start("Large type",listOf(a.cards.first{it.kind=="Case"}))
        screen(a,"compact-question",320,640)
        click("B")
        assertNotNull(a.p.practice!!.draft)
        screen(a,"compact-selected",320,640)
        click("B")
        assertNull(a.p.practice!!.draft)
        a.p.practice=null
        a.p.large=false
        for(c in a.cards.filter{it.kind=="Diagram"}.distinctBy{it.family}) {
            a.mainTab(1)
            a.example(c)
            screen(a,c.family)
        }
        controller.pause().stop().destroy()
    }
}
