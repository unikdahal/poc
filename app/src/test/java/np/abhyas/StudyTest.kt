package np.abhyas

import org.junit.Assert.*
import org.junit.Test
import java.time.LocalDate
import com.google.gson.Gson

class StudyTest {
    @Test fun calendarAndGoals() {
        val p=Progress()
        assertEquals(LocalDate.of(2026,12,21),LocalDate.ofEpochDay(p.startDate))
        assertEquals(15,roadmap.size)
        assertEquals(topicKeys,lessonDays.flatMap{it.topics})
        assertEquals(1,p.dayOn(firstDay.minusDays(1)))
        assertEquals(1,p.dayOn(firstDay))
        assertEquals(11,p.dayOn(LocalDate.of(2026,12,31)))
        assertEquals(12,p.dayOn(LocalDate.of(2027,1,1)))
        assertEquals(15,p.dayOn(LocalDate.of(2027,1,4)))
        assertEquals(15,p.dayOn(firstDay.plusDays(30)))
        assertEquals(modelSplit,(roadmap[10] as PlanDay.Paper).split)
        assertEquals(PlanDay.Repair,roadmap[11])
        assertEquals(evenSplit,(roadmap[12] as PlanDay.Paper).split)
        assertEquals(PlanDay.Applied,roadmap[13])
        assertEquals(PlanDay.Recall,roadmap.last())
        assertEquals("70–75",targetLabel(p.target))
        assertEquals("1 mark to reach 70.",p.scoreFeedback(69))
        for(score in 70..74) assertTrue(p.scoreFeedback(score).contains("Aim for 75"))
        for(score in listOf(75,96)) assertTrue(p.scoreFeedback(score).contains("Stretch goal"))
        p.target=80
        assertEquals("80",targetLabel(p.target))
        assertEquals("5 marks to reach 80.",p.scoreFeedback(75))
        assertEquals("Target of 80 reached.",p.scoreFeedback(80))
    }

    @Test fun oldDefaultsMigrateOnceAndCustomSettingsSurvive() {
        val gson=Gson()
        val old=Progress(startDate=LocalDate.of(2026,12,12).toEpochDay(),target=85)
        old.notes["example"]="Remember this"
        old.grade("example",0,false,1000)
        val json=gson.toJsonTree(old).asJsonObject
        assertTrue(json.has("planVersion"))
        assertEquals(old,readProgress(json))
        json.remove("planVersion")
        val migrated=readProgress(json)
        assertEquals(old.copy(startDate=firstDay.toEpochDay(),target=70),migrated)
        json.addProperty("startDate",20000L)
        json.addProperty("target",80)
        assertEquals(old.copy(startDate=20000L,target=80),readProgress(json))
    }

    @Test fun intervals() {
        val r=Record()
        r.grade(0,false,false)
        assertEquals(10*MINUTE,r.due)
        r.grade(MINUTE,true,false)
        assertEquals(10*MINUTE,r.due)
        assertTrue(r.missed)
        assertFalse(r.firstHit)
        r.grade(r.due,true,true)
        assertEquals(70*MINUTE,r.due)
        r.grade(r.due,true,false)
        assertEquals(1,r.streak)
        val tomorrow=r.due
        r.grade(tomorrow-1,true,false)
        assertEquals(1,r.streak)
        r.grade(tomorrow,true,false)
        assertEquals(tomorrow+3*DAY,r.due)
        r.grade(tomorrow+4*DAY,false,false)
        assertTrue(r.missed)
        assertEquals(0,r.streak)
    }
    @Test fun submitOnce() {
        val p=Progress()
        val s=Session("mock",listOf("a","b","c"),MOCK_TIME)
        s.picks["a"]=0
        s.picks["b"]=1
        p.submit(s,10)
        p.submit(s,11)
        assertEquals(1,p.mocks.size)
        assertEquals(1,s.score)
        assertEquals(2,p.records.size)
        assertFalse("c" in p.records)
        assertEquals(1,p.records.getValue("a").attempts)
    }
}
