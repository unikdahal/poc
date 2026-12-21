package np.abhyas

import kotlin.random.Random
import kotlin.math.min

val chapters = listOf("Electrical & electronics", "Digital logic & processors", "C and C++",
    "Architecture & embedded systems", "Networks & security", "Computation & graphics",
    "Algorithms, databases & OS", "Software engineering & OOAD", "AI & neural networks",
    "Projects & engineering practice")
val topicKeys = (1..10).flatMap { c -> (1..6).map { s -> "$c.$s" } }
val modelSplit = listOf(10,10,11,10,11,11,10,10,11,6)
val evenSplit = List(10) { 10 }
const val MINUTE = 60_000L
const val DAY = 1440 * MINUTE
const val MOCK_TIME = 120 * MINUTE
data class Lesson(val name:String, val body:String)
data class Workshop(val name:String,val prompt:String,val solution:String,val trap:String,val warmup:List<String>)
data class Topic(val title:String, val lessons:List<Lesson>,val guide:Lesson,val workshop:Workshop)
data class Choice(val text:String, val why:String,val cue:String?=null)
data class Card(val id:String,val topic:String,val family:String,val kind:String,val stem:String,
                val figure:String,val note:String,val answers:List<Choice>,val parameter:Int=0) {
    val scenario get() = if(kind=="Case") topic+"-case" else family
    val worked get() = kind=="Numerical" || kind=="Code" || kind=="Diagram"
    val chapter get() = topic.substringBefore('.').toInt()
}
data class Bank(val topics:Map<String,Topic>, val cards:List<Card>)

data class Record(var attempts:Int=0, var correct:Int=0, var streak:Int=0,
                  var due:Long=0, var last:Long=0, var missed:Boolean=false,
                  var firstHit:Boolean=false, var wrong:Int=0, var assisted:Int=0) {
    fun grade(now:Long, hit:Boolean, unsure:Boolean) {
        if(attempts==0)firstHit=hit && !unsure
        if(!hit)wrong++ else if(unsure) assisted++
        attempts++
        if (hit) correct++
        // A correction while the explanation is fresh is practice, not spaced recall.
        if (hit && !unsure && now < due) return
        missed = !hit || unsure
        streak = if (missed) 0 else min(streak+1, 5)
        last=now
        due=now+when {
            !hit -> 10 * MINUTE
            unsure -> 60 * MINUTE
            else -> listOf(0,1,3,7,14,21)[streak] * DAY
        }
    }
}
data class Session(val title:String, val ids:List<String>, val end:Long=0,
                   var index:Int=0, val seed:Long=Random.nextLong(),
                   val picks:MutableMap<String,Int> = mutableMapOf(),
                   val flags:MutableSet<String> = mutableSetOf(),
                   val unsure:MutableSet<String> = mutableSetOf(),
                   var finished:Long=0) {
    var started=System.currentTimeMillis()
    val elapsed=mutableMapOf<String,Long>()
    val eliminated=mutableMapOf<String,MutableSet<Int>>()
    val hints=mutableSetOf<String>()
    var draft:Int?=null
    var flash=false
    val mock get() = end>0
    val full get()=mock && ids.size==100
    val answered get()=picks.count{it.value>=0}
    val retry get()=ids.filter{picks[it]!=0 || it in flags || it in unsure}
    val blanks get()=ids.size-answered
    val duration get()=elapsed.values.sum()
    fun canAnswer(now:Long)=finished==0L && (!mock || now<end)
    fun recordTime(id:String,delta:Long) {
        if(id in ids && delta>0)elapsed[id]=(elapsed[id]?:0)+delta
    }
    val score get() = picks.values.count { it==0 }
    val id get() = ids[index]
    fun order():List<Int> = (0..3).shuffled(Random(seed xor id.hashCode().toLong()))
}
data class Progress(
    val records:MutableMap<String,Record> = mutableMapOf(),
    val saved:MutableSet<String> = mutableSetOf(),
    val notes:MutableMap<String,String> = mutableMapOf(),
    val mocks:MutableList<Session> = mutableListOf(),
    val daily:MutableMap<String,Int> = mutableMapOf(),
    var practice:Session?=null, var exam:Session?=null, var recent:Session?=null,
    val history:MutableList<Session> = mutableListOf(),
    val dailyHits:MutableMap<String,Int> = mutableMapOf(),
    val mistakes:MutableMap<String,String> = mutableMapOf(),
    var target:Int=TARGET, var dailyGoal:Int=30,
    var startDate:Long=np.abhyas.firstDay.toEpochDay(), var minutes:Int=120,
    var conceal:Boolean=false, var dark:Boolean=false, var large:Boolean=false
) {
    val planVersion=2
    fun grade(id:String,pick:Int,unsure:Boolean,now:Long) {
        records.getOrPut(id){Record()}.grade(now,pick==0,unsure)
        val date=java.time.Instant.ofEpochMilli(now).atZone(java.time.ZoneId.systemDefault()).toLocalDate().toString()
        if(pick==0)dailyHits[date]=(dailyHits[date]?:0)+1
        daily[date]=(daily[date]?:0)+1
    }
    fun submit(s:Session, now:Long) {
        if(s.finished!=0L) return
        if(s.mock) {
            // Untouched blanks count against exam marks only. They do not manufacture study history.
            s.picks.forEach { (id,k)-> grade(id,k,id in s.flags,now) }
            mocks.add(0,s)
            if(mocks.size>80)mocks.removeAt(mocks.lastIndex)
            exam=null
        } else {
            history.add(0,s)
            if(history.size>50)history.removeAt(history.lastIndex)
            recent=s
            practice=null
        }
        s.finished=now
    }
}
class Study(val bank:Bank,val p:Progress) {
    val cards=bank.cards
    val byId=cards.associateBy { it.id }
    val groups=cards.groupBy { it.topic }
    fun topic(t:String)=groups.getValue(t)
    fun seen(list:List<Card>)=list.count { it.id in p.records }
    fun accuracy(list:List<Card>):Int? {
        val results=list.mapNotNull { p.records[it.id] }
        val attempts=results.sumOf { it.attempts }
        return if(attempts==0) null else 100*results.sumOf { it.correct }/attempts
    }
    fun weak()=topicKeys.filter { seen(topic(it))>0 }.sortedBy { t ->
        val r=topic(t).mapNotNull { p.records[it.id] }
        (1.0+r.sumOf { it.correct })/(2+r.sumOf { it.attempts }) - 0.25*r.count { it.missed }/r.size
    }
    fun due(now:Long)=cards.filter { (p.records[it.id]?.due?:Long.MAX_VALUE)<=now }
        .sortedBy { p.records.getValue(it.id).due }
    fun fresh(list:List<Card>):List<Card> {
        val familySeen=p.records.keys.mapNotNull { byId[it]?.family }.toSet()
        return list.filter { it.id !in p.records }.shuffled()
            .sortedBy { it.family in familySeen }.distinctBy { it.family }
    }
    val families = cards.groupBy {it.family}
    fun untried():List<Card> {
        val pending=families.values.filter { group-> group.none{it.id in p.records} }
            .map {it.first()}.groupBy{it.topic}
        return lessonDays.flatMap{ day->
            val lists=day.topics.map{pending[it].orEmpty()}
            (0 until lists.maxOf{it.size}).flatMap {index->lists.mapNotNull{it.getOrNull(index)}}
        }
    }
    fun progress(list:List<Card>):Triple<Int,Int,Int> {
        val methods=list.groupBy{it.family}.values
        var started=0;var retained=0
        for(method in methods) {
            val records=method.mapNotNull{p.records[it.id]}
            if(records.isNotEmpty())started++
            if(records.any{it.streak>=2} && records.none{it.missed})retained++
        }
        return Triple(started,retained,methods.size)
    }
    fun recovery(limit:Int,now:Long):List<Card> {
        val missed=cards.filter{p.records[it.id]?.missed==true}
            .sortedBy{p.records.getValue(it.id).due}
        val result=mutableListOf<Card>()
        for(c in missed.distinctBy{it.family}) {
            // If the failed item is still fresh use a different example first.
            val sibling=fresh(families.getValue(c.family)).firstOrNull()
            result+=if(p.records.getValue(c.id).due>now && sibling!=null) sibling else c
            if(result.size==limit)break
        }
        return result
    }
    fun checkpoint(now:Long):Session {
        val chosen=(1..10).flatMap{ chapter->
            val pool=cards.filter{it.chapter==chapter}
            val foundation=session(pool.filter{it.kind=="Concept"},1,now).first()
            val applied=session(pool.filter{it.kind!="Concept" && it.topic!=foundation.topic},1,now).first()
            listOf(foundation,applied)
        }.shuffled()
        return Session("20-question diagnostic",chosen.map{it.id},now+24*MINUTE).apply{started=now}
    }
    fun challenge(t:String)=topic(t).single{it.kind=="Challenge"}

    // Prioritize actual marks lost (including blanks), then flagged correct answers.
    fun reviewTopics(s:Session):List<String> = s.retry.groupBy{byId.getValue(it).topic}.entries
        .sortedWith(compareByDescending<Map.Entry<String,List<String>>> { entry ->
            entry.value.count{s.picks[it]!=0}
        }.thenByDescending{it.value.size}).map{it.key}

    fun guided(t:String,now:Long):List<Card> {
        val list=topic(t)
        val seenFamilies=list.filter {it.id in p.records}.map {it.family}.toSet()
        val review=due(now).firstOrNull{it.topic==t}
        val concepts=list.filter { it.kind=="Concept" && it.id !in p.records }.sortedBy {it.family.last()}
        val test=challenge(t)
        if(test.id !in p.records) {
            val warmup=bank.topics.getValue(t).workshop.warmup.filterNot{it in p.records}.map(byId::getValue)
            val prep=listOfNotNull(review)+warmup+concepts+session(list.filter{it!=test},3,now)
            return prep.distinctBy{it.scenario}.take(2)+test
        }
        val applied=list.filter {it.worked && it.family !in seenFamilies}.randomOrNull()
        val case=list.firstOrNull{it.kind=="Case" && it.id !in p.records}
        return (listOfNotNull(review,case,applied)+concepts+session(list,4,now)).distinctBy{it.scenario}.take(3)
    }
    fun session(list:List<Card>,limit:Int,now:Long):List<Card> {
        val eligible=list.map { it.id }.toHashSet()
        val due=due(now).filter { it.id in eligible }
        val new=fresh(list)
        val old=list.shuffled().sortedBy { p.records[it.id]?.last ?: Long.MAX_VALUE }
        return (due.take((limit+1)/2)+new+due+old).distinctBy { it.family }.take(limit)
    }
    fun mixed(limit:Int,now:Long):List<Card> {
        val pool=weak().take(4).flatMap { topic(it) }
        val targeted=recovery(limit/3,now)
        val focus=session(pool,limit/3,now)
        return (due(now).take(limit/3)+targeted+focus+session(cards,limit+2,now)).distinctBy { it.scenario }.take(limit).shuffled()
    }
    fun mock(split:List<Int>,now:Long):Session {
        val used=p.mocks.flatMap { it.ids }.toSet()
        val pastFamilies=used.mapNotNull {byId[it]?.family}.toSet()
        fun priority(c:Card)=(if(c.id in used) 4 else 0) +
            (if(c.family in pastFamilies) 2 else 0) + (if(c.id in p.records) 1 else 0)
        fun pool(items:List<Card>):List<Card> {
            // Give each method a single draw, even when it has eight sets of numbers.
            val candidates=items.shuffled().sortedBy(::priority).distinctBy {it.scenario}
            return candidates.shuffled().sortedBy(::priority)
        }
        val base=topicKeys.map { pool(topic(it)).first() }
        val excluded=base.map { it.scenario }.toSet()
        val extra=split.flatMapIndexed { i,weight ->
            pool(cards.filter { it.chapter==i+1 && it.scenario !in excluded }).take(weight-6)
        }
        val all=if(split==modelSplit) base+extra else (base+extra).shuffled()
        check(all.size==100 && all.distinctBy { it.family }.size==100)
        return Session(if(split==modelSplit) "Model layout" else "Balanced mock",all.map { it.id },now+p.minutes*MINUTE).apply {started=now}
    }
}
