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
        assertTrue(study.cards.size>=1556)
        assertTrue(study.families.size>=914)
        val diagrams=study.cards.filter{it.kind=="Diagram"}
        assertEquals(diagramFamilies,diagrams.map{it.family}.toSet())
        assertTrue(diagrams.all{it.parameter in 3..10 && it.figure.isNotEmpty()})
        assertTrue(study.cards.all {it.answers.size==4 && it.answers.all{a->a.why.isNotBlank()}})
        val firstPass=study.untried()
        assertEquals(study.families.size,firstPass.distinctBy{it.family}.size)
        assertEquals(topicKeys.take(6),firstPass.take(6).map{it.topic})
        for(day in lessonDays) {
            val core=study.coreSet(day,1234)
            assertEquals(18,core.distinctBy{it.scenario}.size)
            assertEquals(day.topics,core.takeLast(6).map{it.topic})
            assertTrue(core.takeLast(6).all{it.kind=="Challenge"})
            val followUp=study.followUp(day,1234)
            assertEquals(12,followUp.distinctBy{it.scenario}.size)
            assertEquals(day.topics.associateWith{2},followUp.groupingBy{it.topic}.eachCount())
            assertEquals(6,followUp.count{it.kind=="Case"})
        }
        assertEquals(mapOf("Code" to 4,"Numerical" to 4,"Diagram" to 4),
            study.appliedSet(1234).groupingBy{it.kind}.eachCount())
        assertEquals(12,study.repairSet(1234).size)
        assertTrue(study.cards.filter{it.kind=="Concept"}.all{c->
            c.answers.drop(1).all{!it.cue.isNullOrBlank()} && c.answers.first().cue==null
        })
        for(t in topicKeys) {
            assertTrue(bank.topics.getValue(t).guide.body.isNotBlank())
            assertEquals(2,study.topic(t).count{it.kind=="Case"})
            val guided=study.guided(t,1234)
            assertEquals(3,guided.size)
            assertEquals(listOf("Concept","Concept","Challenge"),guided.map{it.kind})
            assertTrue(guided.all{it.topic==t})
            val example=bank.topics.getValue(t).workshop
            assertTrue(example.prompt!=guided.last().stem && example.solution.isNotBlank() && example.trap.isNotBlank())
            assertEquals("$t-challenge-0",guided.last().id)
            assertTrue(study.topic(t).size>=12)
        }
        val mock=study.mock(modelSplit,1234)
        mock.ids.drop(1).forEach{mock.picks[it]=0}
        mock.picks[mock.ids[1]]=1
        mock.flags.add(mock.ids[2])
        study.p.submit(mock,2345)
        val repair=study.repairSet(3456)
        assertEquals(12,repair.distinctBy{it.scenario}.size)
        assertEquals(mock.ids.take(3).toSet(),repair.take(3).map{it.id}.toSet())
        repeat(12) {
            for(split in listOf(modelSplit,evenSplit)) {
                val s=study.mock(split,1234)
                val list=s.ids.map{study.byId.getValue(it)}
                assertEquals(100,list.distinctBy{it.scenario}.size)
                assertEquals(topicKeys.toSet(),list.map{it.topic}.toSet())
                assertEquals(split,(1..10).map {ch->list.count{it.chapter==ch}})
                assertEquals(MOCK_TIME+1234,s.end)
                assertEquals(s.order(),gson.fromJson(gson.toJson(s),Session::class.java).order())
                study.p.submit(s,9999)
            }
        }
        assertEquals(5,study.mixed(5,1234567).size)
    }
    @Test fun reviewByLostMarksAndFinalRecall() {
        val bank=RuntimeEnvironment.getApplication().assets.open("bank.json").bufferedReader().use {
            gson.fromJson(it,Bank::class.java)
        }
        val p=Progress()
        val study=Study(bank,p)
        assertTrue(study.finalRecall().isEmpty())
        for(day in lessonDays) {
            for(t in day.topics) {
                p.grade(study.topic(t).first().id,1,false,100)
                val guided=study.guided(t,100+DAY)
                assertEquals(3,guided.distinctBy{it.scenario}.size)
                assertEquals(study.challenge(t),guided.last())
                p.grade(guided.last().id,if(t.endsWith(".4"))1 else 0,false,200)
            }
        }
        assertEquals((1..10).map{"$it.4"},study.finalRecall())
        val ids=listOf("1.1","2.1","3.1","3.1").mapIndexed{i,t->study.topic(t)[i].id}
        val s=Session("Results",ids,MOCK_TIME)
        s.flags.add(ids[0])
        s.picks[ids[0]]=0
        s.picks[ids[2]]=1
        assertEquals(listOf("3.1","2.1","1.1"),study.reviewTopics(s))
    }

    @Test fun diagnosticRecoveryAndBackup() {
        val bank=RuntimeEnvironment.getApplication().assets.open("bank.json").bufferedReader().use {
            gson.fromJson(it,Bank::class.java)
        }
        val p=Progress()
        val study=Study(bank,p)
        val start=100000000L
        val paper=study.checkpoint(start)
        assertTrue(paper.canAnswer(start+24*MINUTE-1))
        assertFalse(paper.canAnswer(start+24*MINUTE))
        assertFalse(paper.full)
        val items=paper.ids.map{study.byId.getValue(it)}
        assertEquals(20,items.distinctBy{it.topic}.size)
        assertEquals(List(10){2},items.groupingBy{it.chapter}.eachCount().values.toList())
        paper.picks[paper.id]=2
        paper.flags.add(paper.id)
        p.exam=paper
        val id="1.1-series-0"
        p.saved.add(id)
        p.notes[id]="Remember Ω and A"
        p.grade(id,1,false,start)
        assertTrue(study.untried().none{it.family=="1.1-series"})
        val fresh=study.recovery(1,start+MINUTE).single()
        assertNotEquals(id,fresh.id)
        assertEquals("1.1-series",fresh.family)
        assertEquals(id,study.recovery(1,start+10*MINUTE).single().id)
        p.practice=Session("Custom",listOf(fresh.id)).apply{draft=3;eliminated[fresh.id]=mutableSetOf(1,2)}
        fun read(s:String)=Backup.read(s.byteInputStream(),study)
        val encoded=Backup.encode(p)
        val restored=read(encoded)
        assertEquals(p.notes,restored.notes)
        assertEquals(p.saved,restored.saved)
        assertEquals(p.exam,restored.exam)
        assertEquals(3,restored.practice!!.draft)
        assertEquals(p.practice!!.eliminated,restored.practice!!.eliminated)
        assertThrows(Exception::class.java){read(encoded.replace("Remember","Changed"))}
        assertThrows(Exception::class.java){read("{}")}
        p.saved.add("unknown")
        assertThrows(Exception::class.java){read(Backup.encode(p))}
        assertThrows(Exception::class.java){read(" ".repeat(16*1024*1024+1))}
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
