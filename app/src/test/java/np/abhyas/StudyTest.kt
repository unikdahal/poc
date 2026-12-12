package np.abhyas

import org.junit.Assert.*
import org.junit.Test

class StudyTest {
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
