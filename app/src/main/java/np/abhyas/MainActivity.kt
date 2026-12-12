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
    internal lateinit var index:QuestionIndex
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
                } else clock?.apply{
                    text=timeLeft(s)
                    if(s.end-now<=5*MINUTE)setTextColor(colors.red)
                }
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
        body.gravity=Gravity.CENTER
        scroll.isFillViewport=true
        body.addView(ImageView(this).apply {
            setImageResource(R.drawable.ic_abhyas);background=shape(colors.pine,0,22)
        },dp(74),dp(74))
        body.label("Abhyas",28,bold=true,gap=15,center=true)
        body.label("NEC Computer Engineering",14,colors.soft,gap=5,center=true)
        Thread {
            val bank=assets.open("bank.json").bufferedReader().use { gson.fromJson(it,Bank::class.java) }
            val local=gson.fromJson(prefs.getString("progress",null),Progress::class.java)?:Progress()
            val loaded=Study(bank,local)
            val searchIndex=QuestionIndex(bank)
            runOnUiThread {
                if(isDestroyed || isFinishing) return@runOnUiThread
                study=loaded;index=searchIndex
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
    override fun onDestroy() {dialog?.dismiss();handler.removeCallbacks(tick);super.onDestroy()}
    internal fun save() {
        prefs.edit().putString("progress",gson.toJson(p)).apply()
    }
    internal fun toast(s:String)=Toast.makeText(this,s,Toast.LENGTH_SHORT).show()
    internal fun popup()=AlertDialog.Builder(this,if(colors.dark)android.R.style.Theme_Material_Dialog_Alert else android.R.style.Theme_Material_Light_Dialog_Alert)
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
        if(pages.size>1 && android.animation.ValueAnimator.areAnimatorsEnabled()){
            val pane=scroll
            pane.postOnAnimation{
                if(pane.isAttachedToWindow){
                    pane.translationY=dp(7).toFloat()
                    pane.animate().translationY(0f).setDuration(160).setInterpolator(android.view.animation.DecelerateInterpolator()).start()
                }
            }
        }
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
    private val scrollPositions=IntArray(5)
    internal fun mainTab(i:Int) {
        if(pages.size==1)scrollPositions[tab]=scroll.scrollY
        val restore=if(tab==i || pages.size!=1)0 else scrollPositions[i]
        tab=i;pages.clear();offsets.clear()
        open {
            when(i){0->home();1->library();2->review();3->exams();else->insights()}
            navigate(i)
        }
        if(restore>0)scroll.let{pane->pane.post{pane.scrollTo(0,restore)}}
    }
    internal fun heading(eyebrow:String,title:String) {
        if(pages.size>1) {
            top.pad(10,3)
            top.box(true){
                actionIcon(this,11,"Back"){back()}
                label(eyebrow,14,colors.soft,true,weight=1f)
            }
        }
        body.label(title,if(pages.size>1)25 else 29,bold=true,gap=3)
        if(pages.size==1)body.label(eyebrow,14,colors.soft,gap=4)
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
    internal fun topicTile(t:String) {
        body.tile("$t   ${study.bank.topics.getValue(t).title}",status(study.topic(t))){open{detail(t)}}
    }
    internal fun library() {
        heading("10 chapters   ·   60 subsections","Topic library")
        body.box(true,colors.surface,colors.line,pad=15,gap=15){
            icon(15,colors.soft,20);space()
            label("Search concepts and questions",15,colors.soft,weight=1f)
            tap{findQuestions()}
        }
        body.box(true) {
            button("Build a set",true,1f){builder()};space()
            button("Field notes",false,1f){open{notebook()}}
        }
        section("Chapters")
        chaptersList()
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
    internal fun grid(s:Session) {
        open {
            heading("Mock navigator","Question grid")
            val toolbar=top.getChildAt(0) as LinearLayout
            clock=toolbar.label(timeLeft(s),16,colors.teal,true).apply{layoutParams.width=-2;pad(6,0)}
            statRow("${s.answered}" to "Answered","${s.blanks}" to "Blank","${s.flags.size}" to "Flagged")
            fun jumpTo(index:Int){
                s.index=index
                offsets[offsets.lastIndex]=0
                save();back()
            }
            body.box(true) {
                val next=s.ids.indexOfFirst{it !in s.picks}
                if(next>=0)button("First blank",false,1f){jumpTo(next)}
                if(s.flags.isNotEmpty()) {
                    if(next>=0)space()
                    button("Next flag",false,1f){
                        jumpTo((1..s.ids.size).map{(it+s.index)%s.ids.size}.first{s.ids[it] in s.flags})
                    }
                }
            }
            body.label("Filled = answered     •     Star = flagged",13,colors.soft,gap=14)
            foot.pad(16,10)
            foot.button("Submit paper",gap=0){submitDialog(s)}
            repeat(s.ids.size/5) { row ->
                body.box(true) {
                    repeat(5) { col ->
                        val index=row*5+col
                        val id=s.ids[index]
                        if(col>0)space(5)
                        button("${index+1}${if(id in s.flags)"★" else ""}",id in s.picks,1f,6){
                            jumpTo(index)
                        }.apply{
                            pad(1,10)
                            if(index==s.index)background=shape(if(id in s.picks)colors.primary else colors.wash,colors.teal,14)
                            contentDescription="Question ${index+1}, "+(if(id in s.picks)"answered" else "blank")+
                                (if(id in s.flags)", flagged" else "")
                            isSelected=index==s.index
                        }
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
    internal fun note(c:Card) {
        val field=EditText(this).apply {
            setText(p.notes[c.id]);hint="What clue will you remember?"
            setTextColor(colors.ink);setHintTextColor(colors.soft);minLines=2;pad(18,12)
            filters=arrayOf(android.text.InputFilter.LengthFilter(1500))
        }
        sheet("My memory cue"){
            field.background=shape(colors.paper,colors.line,16)
            field.maxLines=5
            addView(field,LinearLayout.LayoutParams(-1,-2))
            button("Save cue"){
                val msg=field.text.toString().trim()
                if(msg.isEmpty())p.notes.remove(c.id) else p.notes[c.id]=msg
                dialog?.dismiss();save();redraw()
            }
        }
    }
    internal fun settings() {
        heading("Personalise","Study settings")
        preferences()
        toggle("Dark theme","Use a darker background for reading.",p.dark){p.dark=!p.dark;colors=Palette(p.dark)}
        toggle("Recall first","Hide choices until you’ve tried recalling the answer.",p.conceal){p.conceal=!p.conceal}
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
