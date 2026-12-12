package np.abhyas

import android.app.AlertDialog
import android.content.Intent
import android.graphics.Color
import android.graphics.Typeface
import android.os.Bundle
import android.os.Handler
import android.os.Looper
import android.view.Gravity
import android.view.View
import android.widget.*
import com.google.gson.Gson
import java.time.*
import java.time.format.DateTimeFormatter
import java.util.Locale

class MainActivity : CanvasActivity() {
    private val gson=Gson()
    private val prefs by lazy { getSharedPreferences("study",MODE_PRIVATE) }
    lateinit var study:Study
    private val p get()=study.p
    private val cards get()=study.cards
    private val now get()=System.currentTimeMillis()
    private val today get()=LocalDate.now()
    private val day get()=(today.toEpochDay()-firstDay.toEpochDay()+1).toInt().coerceIn(1,23)
    private var tab=0
    private val pages=mutableListOf<()->Unit>()
    private var clock:TextView?=null
    private var dialog:AlertDialog?=null
    private val handler=Handler(Looper.getMainLooper())
    private val tick=object:Runnable {
        override fun run() {
            if(::study.isInitialized) p.exam?.let { s ->
                if(now>=s.end) {
                    dialog?.dismiss()
                    finishSet(s)
                    toast("Time is up. Your mock was submitted.")
                } else clock?.text=timeLeft(s)
            }
            handler.postDelayed(this,1000)
        }
    }
    override fun onCreate(state:Bundle?) {
        super.onCreate(state)
        frame()
        body.label("Loading your study desk…",18,colors.teal,true,gap=44,center=true)
        Thread {
            val bank=assets.open("bank.json").bufferedReader().use { gson.fromJson(it,Bank::class.java) }
            val local=gson.fromJson(prefs.getString("progress",null),Progress::class.java)?:Progress()
            val loaded=Study(bank,local)
            runOnUiThread {
                if(isDestroyed || isFinishing) return@runOnUiThread
                study=loaded
                colors=Palette(p.dark)
                mainTab(state?.getInt("tab")?:0)
                val active=when(state?.getString("active")) {
                    "exam" -> p.exam
                    "practice" -> p.practice
                    else -> null
                }
                active?.let { play(it) }
                handler.removeCallbacks(tick)
                tick.run()
            }
        }.start()
    }
    override fun onSaveInstanceState(out:Bundle) {
        super.onSaveInstanceState(out)
        out.putInt("tab",tab)
        out.putString("active",activeMode)
    }
    override fun onPause() { handler.removeCallbacks(tick);super.onPause() }
    override fun onResume() {
        super.onResume()
        handler.removeCallbacks(tick)
        tick.run()
    }
    override fun onDestroy() {handler.removeCallbacks(tick);super.onDestroy()}
    private fun save() {
        prefs.edit().putString("progress",gson.toJson(p)).apply()
    }
    private fun toast(s:String)=Toast.makeText(this,s,Toast.LENGTH_SHORT).show()
    private fun ask(title:String,detail:String,yes:String,action:()->Unit) {
        dialog=AlertDialog.Builder(this).setTitle(title).setMessage(detail)
            .setNegativeButton("Cancel",null).setPositiveButton(yes){_,_->action()}.show()
    }
    private var activeMode=""
    private fun render() {
        clock=null;activeMode=""
        frame()
        pages.last().invoke()
    }
    private fun open(page:()->Unit) {pages.add(page);render()}
    override fun onBackPressed() {
        if(pages.size>1) {pages.removeAt(pages.lastIndex);render()}
        else if(tab!=0) mainTab(0) else finish()
    }
    private fun mainTab(i:Int) {
        tab=i;pages.clear()
        open {
            when(i){0->home();1->library();2->review();else->exams()}
            foot.box(true,pad=6) {
                listOf("Today","Topics","Review","Mocks").forEachIndexed { idx,title ->
                    label(title,14,if(i==idx) colors.teal else colors.soft,i==idx,weight=1f,center=true).apply {
                        minHeight=dp(50)
                        if(i==idx) background=shape(colors.wash,0,14)
                        tap { mainTab(idx) }
                    }
                }
            }
        }
    }
    private fun heading(eyebrow:String,title:String) {
        if(pages.size>1) body.label("‹   Back",16,colors.teal,true).apply {minHeight=dp(46);tap {onBackPressed()}}
        body.kicker(eyebrow,4)
        body.label(title,28,bold=true,gap=4)
    }
    private fun caption(s:String)=body.label(s,15,colors.soft,gap=7)
    private fun timeLeft(s:Session):String {
        val sec=((s.end-now).coerceAtLeast(0)+999)/1000
        return "%02d:%02d".format(Locale.US,sec/60,sec%60)
    }
    private fun date(stamp:Long)=Instant.ofEpochMilli(stamp).atZone(ZoneId.systemDefault())
        .format(DateTimeFormatter.ofPattern("d MMM · HH:mm",Locale.ENGLISH))
    private fun percent(list:List<Card>)=study.accuracy(list)?.let{"$it% correct"}?:"Unseen"
    private fun status(list:List<Card>)="${study.seen(list)}/${list.size} seen   ·   ${percent(list)}"
    private fun topicsFor(d:Int)=topicKeys.drop((d-1)*4).take(4)
    private fun planName(d:Int)=when(d) {
        in 1..15 -> "Learn ${topicsFor(d).first()} – ${topicsFor(d).last()}"
        16 -> "Revisit difficult topics"
        17 -> "Trace code & diagrams"
        18 -> "First timed mock"
        19 -> "Repair missed concepts"
        20 -> "Numerical practice"
        21 -> "Second timed mock"
        22 -> "Final mock & corrections"
        else -> "Light recall & formulas"
    }
    private fun planCards(d:Int):List<Card> = when(d) {
        in 1..15 -> topicsFor(d).flatMap {study.topic(it)}
        16 -> study.weak().take(6).flatMap {study.topic(it)}
        17 -> cards.filter {it.kind=="Code" || it.kind=="Diagram"}
        19 -> missed()
        20 -> cards.filter {it.kind=="Numerical"}
        else -> study.due(now)
    }
    private fun planAction(d:Int) {
        if(d in listOf(18,21,22)) mainTab(3)
        else if(d==23) mainTab(2)
        else {
            val pool=planCards(d)
            if(pool.isEmpty()) mixed()
            else if(d<=15) {
                val sample=topicsFor(d).flatMap { study.guided(it,now) }
                start("Day $d · Core practice",sample)
            } else practice(planName(d),pool,12)
        }
    }
    private fun missed()=cards.filter {p.records[it.id]?.missed==true}
    private fun home() {
        body.box(true) {
            label("Abhyas",27,bold=true,weight=1f)
            button("Settings",false,gap=0){open {settings()}}.layoutParams.width=-2
        }
        caption("NEC   /   Computer Engineering")
        p.exam?.let {s->body.tile("Resume mock   ·   ${timeLeft(s)} left","Timer running   ·   ${s.picks.size} answered"){play(s)}}
        if(p.exam==null) p.practice?.let {s->body.tile("Continue ${s.title}","Question ${s.index+1} of ${s.ids.size}"){play(s)}}
        val n=p.daily[today.toString()]?:0
        body.box(fill=colors.pine,pad=20,gap=16) {
            label("DAY $day  /  23     •     ${today.format(DateTimeFormatter.ofPattern("EEE, d MMM",Locale.ENGLISH)).uppercase()}",12,colors.lime,true)
            label(planName(day),25,Color.WHITE,true,8)
            label(if(day<=15) topicsFor(day).joinToString("  ·  "){study.bank.topics.getValue(it).title}
                else "Review mistakes before you move on.",14,0xffd7eae1.toInt(),gap=6)
            addView(Ridge(this@MainActivity),LinearLayout.LayoutParams(-1,dp(62)).apply { topMargin=dp(12) })
            label(if(day<=15) "Start 12 questions   →" else "Open today’s practice   →",16,colors.pine,true,center=true).apply {
                background=shape(colors.lime,0,13);pad(10,15);tap{ planAction(day) }
            }
        }
        body.box(true,gap=12) {
            button("5 quick MCQs",false,1f,0){mixed()}
            space()
            button("23-day plan",false,1f,0){open{plan()}}
        }
        if(day<=15) body.tile("Today’s lessons","Read the four short introductions before practising"){open {
            heading("Day $day","Start from the basics")
            topicsFor(day).forEach {topicTile(it)}
            body.button("Start 12 questions"){planAction(day)}
        }}
        body.kicker("Your progress")
        val touched=study.weak().size
        body.box(fill=colors.surface,stroke=colors.line,pad=16,gap=8) {
            label("$n today   ·   ${p.records.size} of ${cards.size} seen",17,bold=true)
            meter(touched*100/60)
            label("$touched / 60 topics started   ·   ${percent(cards)}",14,colors.soft,gap=5)
        }
        val due=study.due(now)
        if(due.isNotEmpty())body.tile("Review ${due.size} due","Oldest first  ·  Up to 10 now"){start("Due review",due.take(10))}
        val weak=study.weak().firstOrNull()
        if(weak!=null) {
            body.kicker("Suggested review")
            topicTile(weak)
        } else body.tile("First time here?","Read the first lesson and try a question."){open{detail("1.1")}}
        body.tile("Formula notebook","Worked methods for calculations and traces"){open{notebook()}}
    }
    private fun plan() {
        heading("12 Dec 2026 – 3 Jan 2027","Your 23 days")
        caption("Days 1–15 cover four subsections each. Read each primer, do the core set, then repeat with new questions. Revisit due cards during breaks. Save full mocks for uninterrupted time.")
        for(d in 1..23) {
            val date=firstDay.plusDays(d-1L).format(DateTimeFormatter.ofPattern("d MMM",Locale.ENGLISH))
            body.tile("${if(d==day) "Today  ·  " else ""}Day $d   /   $date",planName(d)){open{
                heading("Day $d   ·   $date",planName(d))
                if(d<=15) topicsFor(d).forEach {topicTile(it)}
                else caption(when(d){
                    18,21,22 -> "Reserve two hours. Flag guesses. Review every error after submitting, then rest."
                    23 -> "Recall key formulas without looking. Review bookmarks and stop early for sleep."
                    else -> "Complete a short set. Explain the solution aloud, then try another set after a break."
                })
                body.button(if(d<=15)"Practise all four topics" else "Open session"){planAction(d)}
            }}
        }
    }
    private fun topicTile(t:String) {
        body.tile("$t   ${study.bank.topics.getValue(t).title}",status(study.topic(t))){open{detail(t)}}
    }
    private fun library() {
        heading("10 chapters   ·   60 subsections","Topic library")
        body.button("Search concepts and questions",false){search()}
        chapters.forEachIndexed { i,c ->
            val list=cards.filter { it.chapter==i+1 }
            body.tile("${i+1}   $c",status(list)){open{
                heading("Chapter ${i+1}",c)
                caption(status(list))
                body.button("Chapter mix   ·   12 questions"){practice(c,list,12)}
                topicKeys.filter {it.startsWith("${i+1}.")}.forEach{topicTile(it)}
            }}
        }
    }
    private fun detail(t:String) {
        val topic=study.bank.topics.getValue(t)
        val list=study.topic(t)
        heading("Section $t",topic.title)
        caption(status(list))
        body.button("Practise this section"){practice("Section $t",list,10)}
        body.kicker("Start here")
        topic.lessons.forEachIndexed { i,l->
            body.box(fill=colors.surface,stroke=colors.line,pad=16,gap=10) {
                label(l.name,18,bold=true)
                label(l.body,16,gap=6)
                button("Learn these four",false) { start(l.name,list.filter{it.family.startsWith("$t-c${i+1}")}.shuffled()) }
            }
        }
        val extra=list.filter{it.kind!="Concept"}
        if(extra.isNotEmpty()) body.button("Applied practice"){practice("Applications $t",extra,10)}
        body.kicker("All questions")
        list.distinctBy {it.family}.forEach {questionTile(it)}
    }
    private fun questionTile(c:Card) {
        val status=when {p.records[c.id]?.missed==true -> "Revisit"; c.id in p.records -> "Seen";else->"New"}
        body.tile(c.stem,"${c.topic}   ·   ${c.kind}   ·   $status"){start("Single question",listOf(c))}
    }
    private fun search() {
        val field=EditText(this).apply {hint="e.g. cache, Thévenin, 7.2";isSingleLine=true}
        dialog=AlertDialog.Builder(this).setTitle("Find a topic or question").setView(field)
            .setPositiveButton("Search"){_,_->
                val term=field.text.toString().trim()
                if(term.isNotBlank()) open{
                    heading("Search results",term)
                    val list=cards.filter { c -> c.topic==term || c.stem.contains(term,true) || c.note.contains(term,true) ||
                            c.answers.first().let {it.text.contains(term,true)||it.why.contains(term,true)} ||
                            study.bank.topics.getValue(c.topic).title.contains(term,true) }
                    caption("${list.size} questions matched. Showing one per family, up to 60.")
                    if(list.isNotEmpty())body.button("Practise results"){practice("Search",list,10)}
                    list.distinctBy {it.family}.take(60).forEach {questionTile(it)}
                }
            }.setNegativeButton("Cancel",null).show()
    }
    private fun notebook() {
        heading("Quick reference","Formula notebook")
        caption("Recall the method before opening a worked example. Each example has three alternative calculations to check against.")
        cards.filter{it.kind!="Concept"}.distinctBy{it.family}.forEach { c ->
            body.tile("${c.topic}   ·   ${study.bank.topics.getValue(c.topic).title}",c.note) {
                practice("Worked example",cards.filter{it.family==c.family},1)
            }
        }
    }
    private fun review() {
        heading("Practice that sticks","Review")
        val due=study.due(now)
        val saved=cards.filter {it.id in p.saved}
        val errors=missed()
        caption("Missed answers return in 10 minutes, guesses in an hour. Confident answers return after 1, 3, 7, 14 and 21 days.")
        if(due.isEmpty()) {
            val next=p.records.values.minOfOrNull{it.due}
            body.tile("Nothing due",next?.let{"Next review  ·  ${date(it)}"}?:"Start a set to schedule reviews.")
        } else body.button("Review due   ·   ${due.size}"){start("Due review",due.take(12))}
        fun collection(name:String,list:List<Card>) {
            body.tile("$name   ·   ${list.size}","Browse or practise selected questions"){open {
                heading("Collection",name)
                if(list.isEmpty())caption("No questions here yet.")
                else {
                    body.button("Practise up to 10"){start(name,list.shuffled().take(10))}
                    list.forEach { c->
                        p.notes[c.id]?.let {caption(it)}
                        questionTile(c)
                    }
                }
            }}
        }
        collection("Missed or unsure",errors)
        collection("Saved",saved)
        collection("My notes",cards.filter{it.id in p.notes})
        p.recent?.let{s->body.tile("Last practice   ·   ${s.score}/${s.ids.size}",s.title){open{summary(s)}}}
        body.kicker("Practice by type")
        for(kind in listOf("Numerical","Code","Diagram","Concept")) {
            val list=cards.filter {it.kind==kind}
            body.tile(kind,status(list)){practice(kind,list,10)}
        }
        body.tile("Formula notebook","Refresh a method and solve an example"){open{notebook()}}
        body.kicker("Learning signals")
        val solid=p.records.values.count{it.streak>=2 && !it.missed}
        body.tile("$solid recalled on separate reviews","Requires two confident correct attempts separated by the scheduled interval. ${p.records.size} distinct questions attempted.")
        body.kicker("Topics to revisit")
        val weak=study.weak()
        if(weak.isEmpty()) caption("Your first answers will build a topic profile.")
        else {
            caption("Ordered by accuracy with extra weight on unresolved mistakes and guesses. Unseen topics are excluded.")
            weak.take(10).forEach{topicTile(it)}
        }
    }
    private fun exams() {
        heading("100 MCQs   ·   120 minutes","Mock exams")
        caption("One mark per correct answer. No deductions in this simulation. Feedback stays hidden until submission. The clock keeps running if you leave.")
        val exam=p.exam
        if(exam!=null) {
            body.button("Resume   ·   ${timeLeft(exam)} remaining"){play(exam)}
            body.button("Submit current paper",false){submitDialog(exam)}
        } else {
            fun option(name:String,description:String,split:List<Int>) {
                body.tile(name,description){
                    ask("Start $name?","Allow two uninterrupted hours. Flag uncertain answers and revisit them from the grid.","Start"){
                        val s=study.mock(split,now)
                        p.exam=s;save();play(s)
                    }
                }
            }
            option("Model layout","One per subsection, then 40 more in chapter order. Chapter counts follow the published example.",modelSplit)
            option("Balanced mock","Ten per chapter, shuffled. Every subsection appears at least once.",evenSplit)
        }
        body.tile("How the paper is set","Model counts, scoring assumptions and sources"){open{sources()}}
        body.kicker("Mock history")
        if(p.mocks.isEmpty())caption("Completed papers and their answer reviews will appear here.")
        else {
            caption("Best ${p.mocks.maxOf{it.score}}/100   ·   ${p.mocks.count {it.score>=80}} at 80+   ·   ${p.mocks.size} attempts")
            p.mocks.forEach {s->body.tile("${s.score}/100   ·   ${s.title}",date(s.finished)){open{summary(s)}}}
        }
    }
    private fun mixed()=start("Quick five",study.mixed(5,now))
    private fun practice(title:String,list:List<Card>,limit:Int)=start(title,study.session(list,limit,now))
    private fun start(title:String,list:List<Card>) {
        if(list.isEmpty()) {toast("No questions available in this set.");return}
        if(p.exam!=null) {
            ask("Mock in progress","Finish your paper before opening other questions. The timer is running.","Resume"){p.exam?.let{play(it)}}
            return
        }
        fun begin() {
            val s=Session(title,list.map{it.id})
            p.practice=s;save();play(s)
        }
        if(p.practice!=null) ask("Replace saved practice?","Your graded answers and notes will be kept. Only the unfinished queue will change.","Replace"){begin()}
        else begin()
    }
    private fun play(s:Session) {
        var revealed=false
        var selected:Int?=null
        var current=s.index
        open {
            if(current!=s.index){selected=null;revealed=false;current=s.index}
            val c=study.byId.getValue(s.id)
            activeMode=if(s.mock)"exam" else "practice"
            val done=!s.mock && s.id in s.picks
            val pick=if(s.mock || done) s.picks[s.id] else selected
            val hidden=p.conceal && !s.mock && !done && !revealed
            val marked=if(s.mock) s.id in s.flags else s.id in p.saved
            body.box(true) {
                label("‹  Exit",16,colors.teal,true,weight=1f).apply {minHeight=dp(48);gravity=Gravity.CENTER_VERTICAL;tap{mainTab(if(s.mock)3 else 0)}}
                if(s.mock) clock=label(timeLeft(s),18,colors.ink,true,weight=1f,center=true)
                else label("${s.index+1} / ${s.ids.size}",16,colors.soft,true,weight=1f,center=true)
                button(if(s.mock){if(marked)"Flagged" else "Flag"}else{if(marked)"Saved" else "Save"},false,1f,0){
                    val set=if(s.mock)s.flags else p.saved
                    if(!set.add(s.id)) set.remove(s.id)
                    save();render()
                }
            }
            body.meter(100*(s.index+1)/s.ids.size)
            body.kicker(if(s.mock)"Question ${s.index+1} of 100" else "${c.topic}   /   ${c.kind}")
            body.label(c.stem,21,bold=true,gap=10)
            if(c.figure.isNotEmpty())body.box(fill=colors.wash,pad=12,gap=14){
                val scroller=HorizontalScrollView(this@MainActivity)
                val t=TextView(this@MainActivity).apply {
                    typeface=Typeface.MONOSPACE;textSize=15f;text=c.figure
                    setTextColor(colors.ink);setTextIsSelectable(true)
                }
                scroller.addView(t);addView(scroller)
            }
            if(done) {
                body.box(fill=if(pick==0)colors.wash else colors.blush,pad=15,gap=14) {
                    label(when(pick){0->"Correct";-1->"Let’s work it out";else->"Review this answer"},18,
                        if(pick==0)colors.teal else colors.red,true)
                    label(c.note,16,gap=6)
                    if(s.finished==0L)label("Next review   ·   ${date(p.records.getValue(c.id).due)}",13,colors.soft,true,8)
                }
            }
            if(hidden) {
                caption("Try to say the answer before you see the options.")
                body.button("Reveal choices",false){revealed=true;render()}
            } else {
                val order=s.order()
                fun choice(k:Int) {
                    val chosen=k==pick
                    val good=done && k==0
                    val bad=done && chosen && k!=0
                    val fill=when {good->colors.wash;bad->colors.blush;chosen->colors.wash;else->colors.surface}
                    val accent=when {good->colors.teal;bad->colors.red;chosen->colors.teal;else->colors.line}
                    body.box(fill=fill,stroke=accent,pad=16,gap=10) {
                        val tag=when {good->if(chosen)"   ·   Correct, your choice" else "   ·   Correct"
                            bad->"   ·   Your choice";else->""}
                        label("${'A'+order.indexOf(k)}    ${c.answers[k].text}$tag",17,
                            if(bad)colors.red else if(good||chosen)colors.teal else colors.ink,true)
                        if(done) label(c.answers[k].why,15,gap=7)
                        else tap {
                            val y=scroll.scrollY
                            if(s.mock) {s.picks[c.id]=k;save()} else selected=k
                            render();scroll.post{scroll.scrollTo(0,y)}
                        }
                    }
                }
                if(done) {
                    choice(0)
                    body.kicker("Why the others don't fit")
                    order.filter{it!=0}.forEach {choice(it)}
                    p.notes[c.id]?.let{caption(it)}
                    body.button("Write a memory cue",false){note(c)}
                } else order.forEach {choice(it)}
            }
            fun move(i:Int) {s.index=i;save();render()}
            fun grade(k:Int,unsure:Boolean) {
                if(s.id in s.picks)return
                s.picks[s.id]=k
                if(unsure)s.unsure.add(s.id)
                p.grade(s.id,k,unsure,now);save();render()
            }
            foot.pad(14,10)
            if(s.mock) {
                foot.box(true) {
                    button("Grid",false,1f,0){grid(s)}
                    space()
                    if(s.index>0){button("Previous",false,1f,0){move(s.index-1)};space()}
                    button(if(s.index==99)"Submit" else "Next",true,1f,0){
                        if(s.index==99)submitDialog(s) else move(s.index+1)
                    }
                }
                if(pick!=null) body.button("Clear answer",false){s.picks.remove(s.id);save();render()}
            } else if(done) {
                foot.button(if(s.index==s.ids.lastIndex)"See results" else "Next question   →",gap=0) {
                    if(s.index==s.ids.lastIndex)finishSet(s) else move(s.index+1)
                }
            } else if(pick==null)foot.button("I don’t know  ·  Teach me",false,gap=0){grade(-1,true)}
            else foot.box(true) {
                button("I’m unsure",false,1f,0){grade(pick,true)};space()
                button("Check answer",true,1.2f,0){grade(pick,false)}
            }
        }
    }
    private fun grid(s:Session) {
        open {
            heading("Mock navigator","Question grid")
            clock=caption("${timeLeft(s)} remaining")
            caption("${s.picks.size} answered   ·   ${100-s.picks.size} blank   ·   ${s.flags.size} flagged")
            caption("Filled means answered. A star marks a flag.")
            body.button("Submit paper"){submitDialog(s)}
            repeat(20) { row ->
                body.box(true) {
                    repeat(5) { col ->
                        val index=row*5+col
                        val id=s.ids[index]
                        if(col>0)space(5)
                        button("${index+1}${if(id in s.flags)"★" else ""}",id in s.picks,1f,6){
                            s.index=index;save();onBackPressed()
                        }.pad(1,10)
                    }
                }
            }
        }
    }
    private fun submitDialog(s:Session)=ask("Submit your paper?",
        "${s.ids.size-s.picks.size} unanswered   ·   ${s.flags.size} flagged. Unanswered questions score zero.","Submit"){finishSet(s)}
    private fun finishSet(s:Session) {
        if(s.finished!=0L)return
        p.submit(s,now);save()
        mainTab(if(s.mock)3 else 2)
        open{summary(s)}
    }
    private fun summary(s:Session) {
        heading(s.title,"${s.score} / ${s.ids.size} correct")
        val retry=s.ids.filter{s.picks[it]!=0 || it in s.unsure || it in s.flags}
        caption("${s.ids.size-s.picks.size} blank   ·   ${retry.size} to revisit   ·   ${date(s.finished)}")
        if(retry.isNotEmpty()) body.button("Retry missed & uncertain"){start("Corrections",retry.map{study.byId.getValue(it)})}
        val groups=s.ids.groupBy {study.byId.getValue(it).chapter}
        body.kicker("By chapter")
        groups.toSortedMap().forEach { (i,ids)->
            val hit=ids.count{s.picks[it]==0}
            body.label("$hit / ${ids.size}   ·   ${chapters[i-1]}",15,bold=true,gap=12)
            body.meter(100*hit/ids.size)
        }
        body.kicker("Answer review")
        s.ids.sortedBy {it !in retry}.forEach { id->
            val c=study.byId.getValue(id)
            val k=s.picks[id]?:-1
            val name=when(k){-1->"Unanswered";0->"Correct";else->"Incorrect"}
            body.tile("Q${s.ids.indexOf(id)+1}   ·   $name${if(id in s.flags || id in s.unsure)"   ★" else ""}",c.stem){
                val copy=Session("Review",listOf(id),finished=s.finished)
                copy.picks[id]=k
                inspect(copy,c)
            }
        }
    }
    private fun inspect(s:Session,c:Card) {
        open {
            heading("Section ${c.topic}",c.stem)
            if(c.figure.isNotBlank())body.label(c.figure,14,gap=10).typeface=Typeface.MONOSPACE
            caption(c.note)
            c.answers.forEachIndexed {i,a->
                body.tile("${if(i==0)"✓  " else ""}${a.text}${if(s.picks[c.id]==i)"   ·   Your choice" else ""}",a.why)
            }
            body.button(if(c.id in p.saved)"Remove from saved" else "Save for later",false){
                if(!p.saved.add(c.id))p.saved.remove(c.id)
                save();render()
            }
            body.button("Add a note"){note(c)}
        }
    }
    private fun note(c:Card) {
        val field=EditText(this).apply {setText(p.notes[c.id]);hint="What clue will you remember?"}
        dialog=AlertDialog.Builder(this).setTitle("My memory cue").setView(field)
            .setPositiveButton("Save"){_,_->
                val msg=field.text.toString().trim().take(1500)
                if(msg.isEmpty())p.notes.remove(c.id) else p.notes[c.id]=msg
                save();render()
            }.setNegativeButton("Cancel",null).show()
    }
    private fun settings() {
        heading("Personalise","Study settings")
        body.tile("Dark theme   ·   ${if(p.dark)"On" else "Off"}","Tap to switch appearance"){
            p.dark=!p.dark;colors=Palette(p.dark);save();render()
        }
        body.tile("Recall first   ·   ${if(p.conceal)"On" else "Off"}","Hide choices until you’ve tried recalling the answer. Practice only."){
            p.conceal=!p.conceal;save();render()
        }
        body.tile("Exam guide & sources","Paper format, assumptions and content notes"){open{sources()}}
        body.kicker("Local progress")
        caption("No account, network access or automatic backup. Save a copy before uninstalling. A backup includes your answers, notes, schedule and mock history. Store it privately.")
        body.button("Export backup"){
            startActivityForResult(Intent(Intent.ACTION_CREATE_DOCUMENT).apply {
                addCategory(Intent.CATEGORY_OPENABLE);type="application/json"
                putExtra(Intent.EXTRA_TITLE,"Abhyas-$today.json")
            },101)
        }
        body.button("Restore from backup",false){
            startActivityForResult(Intent(Intent.ACTION_OPEN_DOCUMENT).apply {
                addCategory(Intent.CATEGORY_OPENABLE);type="application/json"
            },102)
        }
    }
    override fun onActivityResult(requestCode:Int,resultCode:Int,data:Intent?) {
        super.onActivityResult(requestCode,resultCode,data)
        if(resultCode!=RESULT_OK)return
        val uri=data?.data?:return
        try {
            if(requestCode==101) {
                checkNotNull(contentResolver.openOutputStream(uri,"wt")).bufferedWriter().use{gson.toJson(p,it)}
                toast("Backup saved")
            } else if(requestCode==102) {
                val candidate=checkNotNull(contentResolver.openInputStream(uri)).bufferedReader().use {
                    gson.fromJson(it,Progress::class.java)
                }
                check(candidate.records.keys.all{it in study.byId})
                check(candidate.saved.all{it in study.byId} && candidate.notes.keys.all{it in study.byId})
                check(candidate.daily.values.all{it>=0})
                check(candidate.records.values.all {it.correct in 0..it.attempts})
                for(s in candidate.mocks+listOfNotNull(candidate.practice,candidate.exam,candidate.recent)) {
                    check(s.index in s.ids.indices && s.ids.all{it in study.byId} && s.picks.values.all{it in -1..3})
                    check(s.flags.all{it in s.ids} && s.unsure.all{it in s.ids})
                    check(!s.mock || s.ids.size==100)
                }
                ask("Replace local progress?","This backup contains ${candidate.records.size} studied questions and ${candidate.mocks.size} mocks.","Restore"){
                    study=Study(study.bank,candidate)
                    colors=Palette(p.dark);save();mainTab(0)
                }
            }
        } catch(e:Exception){toast("Could not read or write this backup. Check the file and try again.")}
    }
    private fun sources() {
        heading("Independent study aid","Exam guide")
        caption("Original English questions mapped to NEC’s Computer Engineering (ACtE) syllabus. ${cards.size} prompts including variants, ${cards.distinctBy{it.family}.size} distinct question families. No past-paper claims or score guarantees.")
        body.tile("Confirmed in the NEC model","100 questions × 1 mark, four options. The published sample suggests chapter counts of ${modelSplit.joinToString(", ")}. This is one example, not a fixed official quota.")
        body.tile("Practice assumptions","120 minutes, 50/100 as a reported pass benchmark and no negative marking. The balanced layout uses 10 per chapter. Check the admit card and latest Council instructions for your sitting.")
        body.tile("Official material","NEC notice of 21 Nov 2025, Computer Engineering syllabus and model questions. nec.gov.np/notices/69203786a4b9137ecf1c4d38")
        body.tile("Professional practice","NEC Act 2055 with first amendment 2079, Regulations 2057 through third amendment 2080 and fourth amendment 2082. nec.gov.np/page/act-regulations")
        body.tile("How to study","Start with a primer, predict the answer, then explain every choice. Save a short memory cue for a missed rule. Spacing is a study heuristic based on retrieval and distributed practice research by Roediger & Karpicke and Cepeda et al. (2006).")
    }
}
