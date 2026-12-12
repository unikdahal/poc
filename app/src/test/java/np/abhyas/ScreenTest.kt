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
@Config(sdk=[35],qualifiers="w390dp-h844dp-xhdpi")
@GraphicsMode(GraphicsMode.Mode.NATIVE)
class ScreenTest {
    private fun views(v:View):List<View> = if(v is ViewGroup)
        listOf(v)+(0 until v.childCount).flatMap {views(v.getChildAt(it))} else listOf(v)
    private fun screen(a:MainActivity,name:String) {
        val w=a.dp(390);val h=a.dp(790)
        val layout=a.root
        layout.measure(View.MeasureSpec.makeMeasureSpec(w,View.MeasureSpec.EXACTLY),
            View.MeasureSpec.makeMeasureSpec(h,View.MeasureSpec.EXACTLY))
        layout.layout(0,0,w,h)
        assertTrue(a.scroll.height>a.dp(450))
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
            var v:View=checkNotNull(text(s)){s}
            while(!v.isClickable)v=v.parent as View
            assertTrue(v.performClick())
        }
        for(i in 1..300) {
            shadowOf(Looper.getMainLooper()).idle()
            if(text("5 quick MCQs")!=null)break
            Thread.sleep(25)
        }
        screen(a,"today")
        click("Topics");screen(a,"topics")
        click("Electrical & electronics")
        click("Circuits and materials");screen(a,"primer")
        click("Learn these four");screen(a,"practice")
        click("Teach me");screen(a,"feedback")
        click("Exit")
        click("Review");screen(a,"review")
        click("Mocks");screen(a,"mocks")
        val s=a.study.mock(modelSplit,System.currentTimeMillis())
        a.study.p.exam=s
        click("Mocks");click("Resume")
        click("A    ")
        assertEquals(1,s.picks.size)
        assertNull(text("WHY THE OTHERS"))
        click("Flag");click("Grid");screen(a,"grid")
        a.onBackPressed()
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
        a.onBackPressed()
        click("Today");click("Settings");click("Dark theme")
        a.onBackPressed()
        screen(a,"dark")
        controller.pause().stop().destroy()
    }
}
