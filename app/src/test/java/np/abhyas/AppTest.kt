package np.abhyas

import android.os.Looper
import android.view.View
import android.view.ViewGroup
import android.widget.TextView
import com.google.gson.Gson
import org.junit.Assert.*
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.Robolectric
import org.robolectric.RobolectricTestRunner
import org.robolectric.RuntimeEnvironment
import org.robolectric.Shadows.shadowOf
import org.robolectric.annotation.Config

@RunWith(RobolectricTestRunner::class)
@Config(sdk=[34])
class AppTest {
    private val gson=Gson()
    @Test fun packagedContentAndPapers() {
        val bank=RuntimeEnvironment.getApplication().assets.open("bank.json").bufferedReader().use {
            gson.fromJson(it,Bank::class.java)
        }
        val study=Study(bank,Progress())
        assertEquals(60,study.groups.size)
        assertEquals(study.cards.size,study.byId.size)
        assertTrue(study.cards.size>=800)
        assertTrue(study.cards.all {it.answers.size==4 && it.answers.all{a->a.why.isNotBlank()}})
        for(t in topicKeys) {
            val guided=study.guided(t,1234)
            assertEquals(3,guided.size)
            assertTrue(guided.all {it.kind=="Concept" && it.topic==t})
            assertTrue(study.topic(t).size>=12)
        }
        repeat(12) {
            for(split in listOf(modelSplit,evenSplit)) {
                val s=study.mock(split,1234)
                val list=s.ids.map{study.byId.getValue(it)}
                assertEquals(100,list.distinctBy{it.family}.size)
                assertEquals(topicKeys.toSet(),list.map{it.topic}.toSet())
                assertEquals(split,(1..10).map {ch->list.count{it.chapter==ch}})
                assertEquals(MOCK_TIME+1234,s.end)
                assertEquals(s.order(),gson.fromJson(gson.toJson(s),Session::class.java).order())
                study.p.submit(s,9999)
            }
        }
        assertEquals(5,study.mixed(5,1234567).size)
    }
    private fun views(v:View):List<TextView> = when(v) {
        is TextView -> listOf(v)
        is ViewGroup -> (0 until v.childCount).flatMap {views(v.getChildAt(it))}
        else -> emptyList()
    }
    @Test fun practiceFlow() {
        val controller=Robolectric.buildActivity(MainActivity::class.java).setup()
        val a=controller.get()
        fun find(text:String)=views(a.root).firstOrNull{it.text.toString().contains(text)}
        for(i in 1..200) {
            shadowOf(Looper.getMainLooper()).idle()
            if(find("5 quick MCQs")!=null)break
            Thread.sleep(25)
        }
        checkNotNull(find("5 quick MCQs")).performClick()
        checkNotNull(find("Teach me")).performClick()
        assertNotNull(find("WHY THE OTHERS"))
        checkNotNull(find("Next question")).performClick()
        assertEquals(1,a.study.p.practice?.index)
        assertEquals(1,a.study.p.records.size)
        controller.pause().stop().destroy()
    }
}
