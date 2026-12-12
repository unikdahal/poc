package np.abhyas

import android.app.AlertDialog
import androidx.activity.OnBackPressedCallback
import android.os.SystemClock
import android.content.Intent
import android.graphics.Color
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
    internal val gson=Gson()
    internal val prefs by lazy { getSharedPreferences("study",MODE_PRIVATE) }
    lateinit var study:Study
    internal val p get()=study.p
    internal val cards get()=study.cards
    internal val now get()=System.currentTimeMillis()
    internal val today get()=LocalDate.now()
    internal val firstDay get()=LocalDate.ofEpochDay(p.startDate)
    internal val day get()=(today.toEpochDay()-firstDay.toEpochDay()+1).toInt().coerceIn(1,23)
    private var pendingFile:Pair<Int,android.net.Uri>?=null
    internal var tab=0
    internal val pages=mutableListOf<()->Unit>()
    internal var clock:TextView?=null
    internal var dialog:AlertDialog?=null
    internal val handler=Handler(Looper.getMainLooper())
    internal val tick=object:Runnable {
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
        onBackPressedDispatcher.addCallback(this,object:OnBackPressedCallback(true) {
            override fun handleOnBackPressed() { back() }
        })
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
                pendingFile?.let { (request,uri)-> transferFile(request,uri) }
                pendingFile=null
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
    override fun onPause() {
        account()
        if(::study.isInitialized) save()
        handler.removeCallbacks(tick);super.onPause()
    }
    override fun onResume() {
        super.onResume()
        if(timing!=null)since=SystemClock.elapsedRealtime()
        // New reviews and plan dates can become due while the app is in the background.
        if(::study.isInitialized && pages.size==1)redraw()
        handler.removeCallbacks(tick)
        tick.run()
    }
    override fun onDestroy() {handler.removeCallbacks(tick);super.onDestroy()}
    internal fun save() {
        prefs.edit().putString("progress",gson.toJson(p)).apply()
    }
    internal fun toast(s:String)=Toast.makeText(this,s,Toast.LENGTH_SHORT).show()
    internal fun ask(title:String,detail:String,yes:String,action:()->Unit) {
        dialog=AlertDialog.Builder(this).setTitle(title).setMessage(detail)
            .setNegativeButton("Cancel",null).setPositiveButton(yes){_,_->action()}.show()
    }
    internal var activeMode=""
    internal var timing:Session?=null
    internal var timedId=""
    internal var since=0L
    internal val offsets=mutableListOf<Int>()
    internal fun account() {
        timing?.let {
            if(since>0L)it.recordTime(timedId,SystemClock.elapsedRealtime()-since)
        }
        since=0L
    }
    internal fun redraw() {
        val y=scroll.scrollY
        render()
        val current=scroll
        current.post{current.scrollTo(0,y)}
    }
    internal fun render() {
        account();timing=null
        typeScale=if(p.large)1.16f else 1f
        clock=null;activeMode=""
        frame()
        pages.last().invoke()
    }
    internal fun open(page:()->Unit) {
        offsets.add(if(pages.isEmpty())0 else scroll.scrollY)
        pages.add(page);render()
    }
    internal fun back() {
        if(pages.size>1) {
            val y=offsets.removeAt(offsets.lastIndex)
            pages.removeAt(pages.lastIndex);render()
            val current=scroll
            current.post{current.scrollTo(0,y)}
        }
        else if(tab!=0) mainTab(0) else finish()
    }
    internal fun mainTab(i:Int) {
        tab=i;pages.clear();offsets.clear()
        open {
            when(i){0->home();1->library();2->review();3->exams();else->insights()}
            foot.box(true,pad=5) {
                listOf("Today","Topics","Review","Mocks","Progress").forEachIndexed { idx,title ->
                    val fg=if(i==idx)colors.teal else colors.soft
                    box(fill=if(i==idx)colors.wash else colors.surface,pad=5,weight=1f) {
                        icon(idx,fg,21)
                        label(title,11,fg,i==idx,gap=2,center=true)
                        contentDescription=title
                        isSelected=i==idx
                        tap { mainTab(idx) }
                    }
                }
            }
        }
    }
    internal fun heading(eyebrow:String,title:String) {
        if(pages.size>1) body.label("‹   Back",16,colors.teal,true).apply {minHeight=dp(48);gravity=Gravity.CENTER_VERTICAL;tap {back()}}
        body.kicker(eyebrow,4)
        body.label(title,28,bold=true,gap=4)
    }
    internal fun caption(s:String)=body.label(s,15,colors.soft,gap=7)
    internal fun timeLeft(s:Session):String {
        val sec=((s.end-now).coerceAtLeast(0)+999)/1000
        return "%02d:%02d".format(Locale.US,sec/60,sec%60)
    }
    internal fun date(stamp:Long)=Instant.ofEpochMilli(stamp).atZone(ZoneId.systemDefault())
        .format(DateTimeFormatter.ofPattern("d MMM · HH:mm",Locale.ENGLISH))
    internal fun percent(list:List<Card>)=study.accuracy(list)?.let{"$it% correct"}?:"Unseen"
    internal fun status(list:List<Card>):String {
        val (seen,retained,total)=study.progress(list)
        return "$seen/$total methods tried   ·   $retained retained"
    }
    internal fun topicsFor(d:Int)=topicKeys.drop((d-1)*4).take(4)
    internal fun planName(d:Int)=when(d) {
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
    internal fun planCards(d:Int):List<Card> = when(d) {
        in 1..15 -> topicsFor(d).flatMap {study.topic(it)}
        16 -> study.weak().take(6).flatMap {study.topic(it)}
        17 -> cards.filter {it.kind=="Code" || it.kind=="Diagram"}
        19 -> missed()
        20 -> cards.filter {it.kind=="Numerical"}
        else -> study.due(now)
    }
    internal fun planAction(d:Int) {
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
    internal fun missed()=cards.filter {p.records[it.id]?.missed==true}
    internal fun plan() {
        heading("$firstDay – ${firstDay.plusDays(22)}","Your 23 days")
        caption("Days 1–15 cover four subsections each. Read each primer, do the core set, then repeat with new questions. Revisit due cards during breaks. Save full mocks for uninterrupted time.")
        body.button("Syllabus coverage",false){open{coverage()}}
        for(d in 1..23) {
            val date=firstDay.plusDays(d-1L).format(DateTimeFormatter.ofPattern("d MMM",Locale.ENGLISH))
            body.tile("${if(d==day) "Today  ·  " else ""}Day $d   /   $date",planName(d)+if(d<=15)"   ·   ${topicsFor(d).count{study.seen(study.topic(it))>0}}/4 started" else ""){open{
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
    internal fun topicTile(t:String) {
        body.tile("$t   ${study.bank.topics.getValue(t).title}",status(study.topic(t))){open{detail(t)}}
    }
    internal fun library() {
        heading("10 chapters   ·   60 subsections","Topic library")
        body.button("Search concepts and questions",false){search()}
        body.box(true) {
            button("Build a set",true,1f){builder()};space()
            button("Field notes",false,1f){open{notebook()}}
        }
        body.kicker("Chapters")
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
    internal fun detail(t:String) {
        val topic=study.bank.topics.getValue(t)
        val list=study.topic(t)
        heading("Section $t",topic.title)
        caption(status(list))
        body.box(fill=colors.pine,pad=17,gap=15){
            label("GUIDED CASE    /    $t",12,colors.lime,true)
            label(topic.guide.name,21,Color.WHITE,true,gap=6)
            label(topic.guide.body,16,0xffe3f5ed.toInt(),gap=8)
            label(list.first{it.kind=="Case"}.stem.substringBefore("\n\n"),15,colors.lime,gap=12)
            button("Predict & apply   →",false){start(topic.guide.name,list.filter{it.kind=="Case"})}
        }
        body.button("Practise this section"){practice("Section $t",list,10)}
        body.button("Recall without options",false){start("Recall $t",study.session(list.filter{it.kind=="Concept"},6,now),true)}
        body.kicker("Concept lessons")
        topic.lessons.forEachIndexed { i,l->
            body.box(fill=colors.surface,stroke=colors.line,pad=16,gap=10) {
                label(l.name,18,bold=true)
                label(l.body,16,gap=6)
                button("Learn these four",false) { start(l.name,list.filter{it.family.startsWith("$t-c${i+1}")}.shuffled()) }
            }
        }
        val extra=list.filter{it.kind!="Concept" && it.kind!="Case"}
        if(extra.isNotEmpty()) {
            body.button("Applied practice"){practice("Applications $t",extra,10)}
            body.button("Walk through examples",false){open{methods(extra,topic.title)}}
        }
        body.kicker("Browse by method")
        list.distinctBy {it.family}.forEach {questionTile(it)}
    }
    internal fun questionTile(c:Card) {
        val status=when {p.records[c.id]?.missed==true -> "Revisit"; c.id in p.records -> "Seen";else->"New"}
        body.tile(c.stem,"${c.topic}   ·   ${c.kind}   ·   $status"){start("Single question",listOf(c))}
    }
    internal fun search() {
        val field=EditText(this).apply {hint="e.g. cache, Thévenin, 7.2";isSingleLine=true}
        dialog=AlertDialog.Builder(this).setTitle("Find a topic or question").setView(field)
            .setPositiveButton("Search"){_,_->
                val term=field.text.toString().trim()
                if(term.isNotBlank()) open{
                    heading("Search results",term)
                    val list=cards.filter { c -> c.topic==term || c.stem.contains(term,true) || c.figure.contains(term,true) || p.notes[c.id]?.contains(term,true)==true || c.note.contains(term,true) ||
                            c.answers.first().let {it.text.contains(term,true)||it.why.contains(term,true)} ||
                            study.bank.topics.getValue(c.topic).title.contains(term,true) }
                    caption("${list.size} questions matched. Showing one per family, up to 60.")
                    if(list.isNotEmpty())body.button("Practise results"){practice("Search",list,10)}
                    list.distinctBy {it.family}.take(60).forEach {questionTile(it)}
                }
            }.setNegativeButton("Cancel",null).show()
    }
    internal fun review() {
        heading("Spaced repetition","Review")
        val due=study.due(now)
        val saved=cards.filter {it.id in p.saved}
        val errors=missed()
        body.box(true) {
            button("Flash recall",false,1f){start("Flash recall",study.session(cards.filter{it.kind=="Concept"},8,now),true)}
            space()
            button("Build a set",false,1f){builder()}
        }
        if(errors.isNotEmpty())body.tile("Repair a mistake","Try a different example of a missed calculation, or recall a missed idea."){start("Repair practice",study.recovery(8,now))}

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
        for(kind in listOf("Case","Numerical","Code","Diagram","Concept")) {
            val list=cards.filter {it.kind==kind}
            body.tile(kind,status(list)){practice(kind,list,10)}
        }
        body.tile("Field notes","Refresh a method and solve an example"){open{notebook()}}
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
    internal fun exams() {
        heading("100 MCQs   ·   ${p.minutes} minutes","Mock exams")
        caption("One mark per correct answer. No deductions in this simulation. Feedback stays hidden until submission. The clock keeps running if you leave.")
        val exam=p.exam
        if(exam!=null) {
            body.button("Resume   ·   ${timeLeft(exam)} remaining"){play(exam)}
            body.button("Submit current paper",false){submitDialog(exam)}
        } else {
            body.box(fill=colors.pine,pad=17,gap=15) {
                label("QUICK DIAGNOSTIC",12,colors.lime,true)
                label("20 questions · 24 minutes",20,Color.WHITE,true,gap=5)
                label("One foundation and one applied question per chapter. Check your baseline before a full paper.",15,0xffe0f1ea.toInt(),gap=6)
                button("Start diagnostic",false){
                    ask("Start the diagnostic?","The clock keeps running after you leave. Answers appear at submission.","Start"){
                        val s=study.checkpoint(now);p.exam=s;save();play(s)
                    }
                }
            }
            body.kicker("Full papers")
            fun option(name:String,description:String,split:List<Int>) {
                body.tile(name,description){
                    ask("Start $name?","Allow ${p.minutes} uninterrupted minutes. Flag uncertain answers and revisit them from the grid.","Start"){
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
            val full=p.mocks.filter{it.full}
            if(full.isNotEmpty())caption("Best ${full.maxOf{it.score}}/100   ·   ${full.count {it.score>=p.target}} at ${p.target}+   ·   ${full.size} full papers")
            p.mocks.forEach {s->body.tile("${s.score}/${s.ids.size}   ·   ${s.title}",date(s.finished)){open{summary(s)}}}
        }
    }
    internal fun mixed()=start("Quick five",study.mixed(5,now))
    internal fun practice(title:String,list:List<Card>,limit:Int)=start(title,study.session(list,limit,now))
    internal fun start(title:String,list:List<Card>,flash:Boolean=false) {
        if(list.isEmpty()) {toast("No questions available in this set.");return}
        if(p.exam!=null) {
            ask("Mock in progress","Finish your paper before opening other questions. The timer is running.","Resume"){p.exam?.let{play(it)}}
            return
        }
        fun begin() {
            val s=Session(title,list.map{it.id}).also{it.flash=flash}
            p.practice=s;save();play(s)
        }
        if(p.practice!=null) ask("Replace saved practice?","Your graded answers and notes will be kept. Only the unfinished queue will change.","Replace"){begin()}
        else begin()
    }
    internal fun play(s:Session) {
        var revealed=false
        var selected:Int?=s.draft
        var current=s.index
        open {
            if(current!=s.index){selected=null;revealed=false;current=s.index}
            val c=study.byId.getValue(s.id)
            activeMode=if(s.mock)"exam" else "practice"
            val done=!s.mock && s.id in s.picks
            if(!done){timing=s;timedId=s.id;since=SystemClock.elapsedRealtime()}
            val pick=if(s.mock || done) s.picks[s.id] else selected
            val hidden=(p.conceal || s.flash) && !s.mock && !done && !revealed && selected==null
            val marked=if(s.mock) s.id in s.flags else s.id in p.saved
            body.box(true) {
                label("‹  Exit",16,colors.teal,true,weight=1f).apply {minHeight=dp(48);gravity=Gravity.CENTER_VERTICAL;tap{mainTab(if(s.mock)3 else 0)}}
                if(s.mock) clock=label(timeLeft(s),18,colors.ink,true,weight=1f,center=true)
                else label("${s.index+1} / ${s.ids.size}",16,colors.soft,true,weight=1f,center=true)
                button(if(s.mock){if(marked)"Flagged" else "Flag"}else{if(marked)"Saved" else "Save"},false,1f,0){
                    if(!s.canAnswer(now))return@button
                    val set=if(s.mock)s.flags else p.saved
                    if(!set.add(s.id)) set.remove(s.id)
                    save();render()
                }
            }
            body.meter(100*(s.index+1)/s.ids.size)
            body.kicker(if(s.mock)"Question ${s.index+1} of ${s.ids.size}" else "${c.topic}   /   ${c.kind}")
            prompt(c)
            body.box(true,gap=10) {
                button("Scratchpad",false,1f,0){scratch(c)}
                if(!done && !s.mock && !s.flash){
                    space()
                    button(if(s.id in s.hints)"Hint used" else "Get a hint",false,1f,0){s.hints.add(s.id);save();redraw()}
                }
            }
            if(s.id in s.hints && !done)body.tile("Think about this",c.note)

            visual(c)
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
                body.button(if(s.flash)"Turn card over" else "Reveal choices",false){revealed=true;render()}
            } else if(s.flash && !done) {
                body.box(fill=colors.wash,pad=18,gap=12){
                    label(c.answers.first().text,21,colors.teal,true)
                    label(c.answers.first().why,16,gap=8)
                    label(c.note,15,colors.soft,gap=9)
                }
            } else {
                val order=s.order()
                if(!done && !s.flash)body.label("Hold a choice to cross it out",13,colors.soft,gap=9)
                fun choice(k:Int) {
                    val chosen=k==pick
                    val crossed=!done && s.eliminated[c.id]?.contains(k)==true
                    val good=done && k==0
                    val bad=done && chosen && k!=0
                    val fill=when {good->colors.wash;bad->colors.blush;chosen->colors.wash;else->colors.surface}
                    val accent=when {good->colors.teal;bad->colors.red;chosen->colors.teal;else->colors.line}
                    body.box(fill=fill,stroke=accent,pad=16,gap=10) {
                        val tag=when {good->if(chosen)"   ·   Correct, your choice" else "   ·   Correct"
                            bad->"   ·   Your choice";else->""}
                        val answerText=label("${'A'+order.indexOf(k)}    ${c.answers[k].text}$tag",17,
                            if(bad)colors.red else if(good||chosen)colors.teal else colors.ink,true)
                        if(!done) {
                            isSelected=chosen
                            contentDescription=answerText.text.toString()+when {
                                chosen->", selected"
                                crossed->", eliminated. Tap to restore."
                                else->", hold to eliminate"
                            }
                        }
                        if(crossed) {
                            answerText.paintFlags=answerText.paintFlags or android.graphics.Paint.STRIKE_THRU_TEXT_FLAG
                            answerText.setTextColor(colors.soft)
                        }
                        if(!done) setOnLongClickListener {
                            if(!chosen && s.canAnswer(now)){
                                val set=s.eliminated.getOrPut(c.id){mutableSetOf()}
                                if(!set.add(k))set.remove(k)
                                save();redraw()
                            }
                            true
                        }
                        if(done) {
                            label(c.answers[k].why,15,gap=7)
                            if(k!=0)c.answers[k].cue?.let {
                                label("When this would fit",13,colors.teal,true,gap=9)
                                label(it,14,colors.soft,gap=3)
                            }
                        }
                        else tap {
                            if(!s.canAnswer(now))return@tap
                            if(crossed)s.eliminated[c.id]?.remove(k)
                            else if(s.mock) s.picks[c.id]=k else {selected=k;s.draft=k}
                            save();redraw()
                        }
                    }
                }
                if(done) {
                    choice(0)
                    if(pick!=0 || s.id in s.unsure) classify(c)

                    body.kicker("Why the others don't fit")
                    order.filter{it!=0}.forEach {choice(it)}
                    p.notes[c.id]?.let{caption(it)}
                    body.button("Write a memory cue",false){note(c)}
                    caption("Question ID  ·  ${c.id}")
                } else order.forEach {choice(it)}
            }
            fun move(i:Int) {account();s.index=i;s.draft=null;save();render()}
            fun grade(k:Int,unsure:Boolean) {
                if(s.id in s.picks)return
                account()
                s.picks[s.id]=k;s.draft=null
                val assisted=unsure || s.id in s.hints
                if(assisted)s.unsure.add(s.id)
                p.grade(s.id,k,assisted,now);save();render()
            }
            foot.pad(14,10)
            if(s.mock) {
                foot.box(true) {
                    button("Grid",false,1f,0){grid(s)}
                    space()
                    if(s.index>0){button("Previous",false,1f,0){move(s.index-1)};space()}
                    button(if(s.index==s.ids.lastIndex)"Submit" else "Next",true,1f,0){
                        if(s.index==s.ids.lastIndex)submitDialog(s) else move(s.index+1)
                    }
                }
                if(pick!=null) body.button("Clear answer",false){if(s.canAnswer(now)){s.picks.remove(s.id);save();render()}}
            } else if(done) {
                foot.button(if(s.index==s.ids.lastIndex)"See results" else "Next question   →",gap=0) {
                    if(s.index==s.ids.lastIndex)finishSet(s) else move(s.index+1)
                }
            } else if(s.flash) {
                if(revealed)foot.box(true) {
                    button("Missed it",false,1f,0){grade(-1,true)};space()
                    button("Recalled",true,1f,0){grade(0,false)}
                }
            } else if(pick==null)foot.button("I don’t know  ·  Teach me",false,gap=0){grade(-1,true)}
            else foot.box(true) {
                button("I’m unsure",false,1f,0){grade(pick,true)};space()
                button("Check answer",true,1.2f,0){grade(pick,false)}
            }
        }
    }
    internal fun grid(s:Session) {
        open {
            heading("Mock navigator","Question grid")
            clock=caption("${timeLeft(s)} remaining")
            caption("${s.picks.size} answered   ·   ${s.blanks} blank   ·   ${s.flags.size} flagged")
            caption("Filled means answered. A star marks a flag.")
            body.button("Submit paper"){submitDialog(s)}
            body.box(true) {
                val next=s.ids.indexOfFirst{it !in s.picks}
                if(next>=0)button("First blank",false,1f){s.index=next;save();back()}
                if(s.flags.isNotEmpty()) {
                    space()
                    button("Next flag",false,1f){
                        s.index=(1..s.ids.size).map{(it+s.index)%s.ids.size}.first{s.ids[it] in s.flags}
                        save();back()
                    }
                }
            }
            repeat(s.ids.size/5) { row ->
                body.box(true) {
                    repeat(5) { col ->
                        val index=row*5+col
                        val id=s.ids[index]
                        if(col>0)space(5)
                        button("${index+1}${if(id in s.flags)"★" else ""}",id in s.picks,1f,6){
                            s.index=index;save();back()
                        }.pad(1,10)
                    }
                }
            }
        }
    }
    internal fun submitDialog(s:Session)=ask("Submit your paper?",
        "${s.ids.size-s.picks.size} unanswered   ·   ${s.flags.size} flagged. Unanswered questions score zero.","Submit"){finishSet(s)}
    internal fun finishSet(s:Session) {
        if(s.finished!=0L)return
        account();p.submit(s,now);save()
        mainTab(if(s.mock)3 else 2)
        open{summary(s)}
    }
    internal fun summary(s:Session) {
        heading(s.title,"${s.score} / ${s.ids.size} correct")
        val retry=s.retry
        resultStats(s)
        val gaps=if(s.mock)"${s.blanks} blank" else "${s.picks.values.count{it<0}} revealed"
        caption("$gaps   ·   ${retry.size} to revisit   ·   ${date(s.finished)}")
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
            val name=when(k){-1->if(s.mock)"Unanswered" else "Teach me";0->"Correct";else->"Incorrect"}
            body.tile("Q${s.ids.indexOf(id)+1}   ·   $name${if(id in s.flags || id in s.unsure)"   ★" else ""}",c.stem){
                val copy=Session("Review",listOf(id),finished=s.finished)
                copy.picks[id]=k
                inspect(copy,c)
            }
        }
    }
    internal fun inspect(s:Session,c:Card) {
        open {
            heading("Section ${c.topic}",study.bank.topics.getValue(c.topic).title)
            prompt(c)
            visual(c)
            caption(c.note)
            c.answers.forEachIndexed {i,a->
                body.tile("${if(i==0)"✓  " else ""}${a.text}${if(s.picks[c.id]==i)"   ·   Your choice" else ""}",a.why+(a.cue?.let{"\n\nWhen this would fit\n$it"}?:""))
            }
            body.button(if(c.id in p.saved)"Remove from saved" else "Save for later",false){
                if(!p.saved.add(c.id))p.saved.remove(c.id)
                save();render()
            }
            body.button("Add a note"){note(c)}
            if(s.picks[c.id]!=0)classify(c)
            body.button("Review the lesson",false){open{detail(c.topic)}}
            caption("Question ID  ·  ${c.id}")
        }
    }
    internal fun note(c:Card) {
        val field=EditText(this).apply {setText(p.notes[c.id]);hint="What clue will you remember?"}
        dialog=AlertDialog.Builder(this).setTitle("My memory cue").setView(field)
            .setPositiveButton("Save"){_,_->
                val msg=field.text.toString().trim().take(1500)
                if(msg.isEmpty())p.notes.remove(c.id) else p.notes[c.id]=msg
                save();render()
            }.setNegativeButton("Cancel",null).show()
    }
    internal fun settings() {
        heading("Personalise","Study settings")
        preferences()
        body.tile("Dark theme   ·   ${if(p.dark)"On" else "Off"}","Tap to switch appearance"){
            p.dark=!p.dark;colors=Palette(p.dark);save();render()
        }
        body.tile("Recall first   ·   ${if(p.conceal)"On" else "Off"}","Hide choices until you’ve tried recalling the answer. Practice only."){
            p.conceal=!p.conceal;save();render()
        }
        body.tile("Privacy & data","What stays on your phone and how to clear it"){open{privacy()}}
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
        if(requestCode!=101 && requestCode!=102)return
        if(!::study.isInitialized)pendingFile=requestCode to uri
        else transferFile(requestCode,uri)
    }
    private fun transferFile(requestCode:Int,uri:android.net.Uri) {
        val snapshot=if(requestCode==101) Backup.encode(p) else null
        val source=study
        Thread {
            try {
                if(snapshot!=null) {
                    checkNotNull(contentResolver.openOutputStream(uri,"wt")).bufferedWriter().use{it.write(snapshot)}
                    runOnUiThread {if(!isDestroyed)toast("Backup saved")}
                } else {
                    val candidate=checkNotNull(contentResolver.openInputStream(uri)).use{Backup.read(it,source)}
                    runOnUiThread {
                        if(isDestroyed || isFinishing || source!==study)return@runOnUiThread
                        ask("Replace local progress?","This backup contains ${candidate.records.size} studied questions and ${candidate.mocks.size} timed papers.","Restore"){
                            study=Study(source.bank,candidate)
                            colors=Palette(p.dark);save();mainTab(0)
                            p.exam?.takeIf{it.end<=now}?.let{finishSet(it)}
                        }
                    }
                }
            } catch(e:Exception){runOnUiThread {if(!isDestroyed)toast("Could not read or write this backup. Check the file and try again.")}}
        }.start()
    }
    internal fun sources() {
        heading("Independent study aid","Exam guide")
        caption("Original English questions mapped to NEC’s Computer Engineering (ACtE) syllabus. ${cards.size} prompts including variants, ${cards.distinctBy{it.family}.size} distinct question families. No past-paper claims or score guarantees.")
        body.tile("Confirmed in the NEC model","100 questions × 1 mark, four options. The published sample suggests chapter counts of ${modelSplit.joinToString(", ")}. This is one example, not a fixed official quota.")
        body.tile("Practice assumptions","120 minutes by default, 50/100 as a reported pass benchmark and no negative marking. The balanced layout uses 10 per chapter. Check the admit card and latest Council instructions for your sitting.")
        body.tile("Official material","NEC notice of 21 Nov 2025, Computer Engineering syllabus and model questions. nec.gov.np/notices/69203786a4b9137ecf1c4d38")
        body.tile("Professional practice","NEC Act 2055 with first amendment 2079, Regulations 2057 through third amendment 2080 and fourth amendment 2082. nec.gov.np/page/act-regulations")
        body.tile("How to study","Start with a primer, predict the answer, then explain every choice. Save a short memory cue for a missed rule. Spacing is a study heuristic based on retrieval and distributed practice research by Roediger & Karpicke and Cepeda et al. (2006).")
    }
}
