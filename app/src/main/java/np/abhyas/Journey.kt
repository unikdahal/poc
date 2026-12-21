package np.abhyas

import android.view.View
import java.time.format.DateTimeFormatter
import java.util.Locale

private fun MainActivity.startPaper(name:String,split:List<Int>) {
    p.exam?.let { play(it);return }
    ask("Start $name?","You have ${p.minutes} minutes. No deductions in this simulation. Flag uncertain answers and use the grid to return to them. The timer continues outside the app. Feedback appears after submission.","Start"){
        val s=study.mock(split,now)
        p.exam=s;save();play(s)
    }
}

internal fun MainActivity.planAction(task:PlanDay) {
    when(task) {
        is PlanDay.Chapter -> start("Day ${task.number} · Core practice",study.coreSet(task,now))
        is PlanDay.Paper -> startPaper(task.title,task.split)
        PlanDay.Repair -> start(task.title,study.repairSet(now))
        PlanDay.Applied -> start(task.title,study.appliedSet(now))
        PlanDay.Recall -> open{notebook()}
    }
}

internal fun MainActivity.planDetails(task:PlanDay) {
    when(task) {
        is PlanDay.Chapter -> {
            caption(task.focus)
            link("Study 6 worked examples","Predict each answer, then check the reasoning",1,0){workshop(task.topics)}
            body.button("12 follow-up questions",false) {
                start("Day ${task.number} · Follow-up",study.followUp(task,now))
            }
        }
        is PlanDay.Paper -> {
            val reserve=maxOf(1,p.minutes/10)
            caption("Aim for ${targetLabel(p.target)} marks. Allow ${p.minutes-reserve} minutes for 100 questions and keep $reserve minutes for blanks and flags.")
            caption(if(task.split==modelSplit) "On your first pass, flag slow calculations and move on. After submission, separate missed rules from time pressure."
                else "Expect the chapters to be mixed. Before choosing, identify the unit, sign or condition that rules out the closest alternative.")
        }
        PlanDay.Repair,PlanDay.Applied -> {
            caption(if(task==PlanDay.Repair) "Retry blanks, errors and guesses from your latest full paper. Use weak sections to fill any gaps."
                else "Review the last paper, then try four calculations, four code traces and four diagrams. Save a cue for each mistake.")
            p.mocks.firstOrNull{it.full}?.let { paper ->
                mockWorkshop(paper)
                body.tile("Review latest mock   ·   ${paper.score}/100",p.scoreFeedback(paper.score)){open{summary(paper)}}
            }
        }
        PlanDay.Recall -> {
            caption("Recall familiar rules for up to 15 minutes. Stop early, rest and check your admit card for your time and venue.")
            val recall=study.finalRecall()
            if(recall.isNotEmpty())link("Recall without options","One example per studied chapter",13,3){workshop(recall,light=true)}
        }
    }
}

internal fun MainActivity.openPlan() {
    var active=day
    open {
        heading("Study calendar","Your ${roadmap.size} days")
        val format=DateTimeFormatter.ofPattern("d MMM",Locale.ENGLISH)
        val lastDay=firstDay.plusDays(roadmap.lastIndex.toLong())
        val status=when {
            today<firstDay -> "Starts soon"
            today>lastDay -> "Plan ended"
            else -> "Today is day $day"
        }
        caption("${firstDay.format(format)} – ${lastDay.format(format)}    ·    $status")
        caption("Full paper target   ·   ${targetLabel(p.target)} / 100")
        (1..roadmap.size).chunked(5).forEach {row->
            body.box(true,gap=7) {
                row.forEachIndexed { i,d->
                    if(i>0)space(5)
                    val task=roadmap[d-1]
                    val current=active==d
                    val isToday=today==firstDay.plusDays(d-1L)
                    val started=task is PlanDay.Chapter && task.topics.any{study.seen(study.topic(it))>0}
                    val mock=task is PlanDay.Paper
                    val fill=when{current->colors.primary;mock->colors.lilac;started->colors.mint;else->colors.surface}
                    val ink=when{current->colors.onPrimary;mock->colors.violet;started->colors.green;else->colors.ink}
                    label("$d",14,ink,true,weight=1f,center=true).apply {
                        minHeight=dp(48);isSelected=current
                        background=shape(fill,if(isToday)colors.teal else 0,14)
                        contentDescription="Day $d, ${task.title}"+(if(started)", started" else "")+(if(isToday)", today" else "")
                        tap { active=d;redraw() }
                    }
                }
            }
        }
        body.box(true,gap=14){
            listOf("Started" to colors.green,"Mock" to colors.violet,"Selected" to colors.teal).forEach{(title,tint)->
                addView(View(context).apply{background=shape(tint,0,6)},dp(8),dp(8))
                space(5);label(title,12,colors.soft,weight=1f)
            }
        }
        val d=active
        section("Day $d   ·   ${firstDay.plusDays(d-1L).format(format)}")
        val task=roadmap[d-1]
        body.label(task.title,17,bold=true)
        planDetails(task)
        if(task is PlanDay.Chapter){
            task.topics.forEach{topicTile(it)}
            body.button("Syllabus coverage",false){open{coverage()}}
        }
        foot.pad(16,10)
        foot.button(task.action,gap=0){planAction(task)}
    }
}

internal fun MainActivity.review() {
    heading("Your next recall, mistakes and saved work","Review")
    val due=study.due(now)
    val errors=missed()
    val next=p.records.values.minOfOrNull{it.due}
    val queue=due.take(12)
    when {
        queue.isNotEmpty()->hero(1,"DUE NOW","${due.size} to review","Start with the oldest","Review ${queue.size} now   →"){start("Due review",queue)}
        errors.isNotEmpty()->hero(1,"NEEDS PRACTICE","${errors.size} to revisit",next?.let{"Due ${date(it)}"}?:"Try a fresh example","Repair mistakes   →"){
            start("Repair practice",study.recovery(8,now))
        }
        else->hero(1,"SPACED RECALL",if(next==null)"Start a review" else "All caught up",
            next?.let{"Next ${date(it)}"}?:"8 short flashcards","Flash recall   →"){flash()}
    }
    body.box(true){
        if(due.isNotEmpty() || errors.isNotEmpty())button("Flash recall",false,1f){flash()}
        else button("Field notes",false,1f){open{notebook()}}
        space(8)
        button("Build a set",false,1f){builder()}
    }
    section("Collections","Schedule"){open{
        heading("Spaced repetition","Review schedule")
        caption("An incorrect answer returns in 10 minutes. An assisted or uncertain correct answer returns in an hour. Confident recalls return after 1, 3, 7, 14 and 21 days.")
        val ordered=p.records.entries.sortedBy{it.value.due}
        if(ordered.isEmpty())body.tile("No reviews scheduled","Answer a question to add it here.")
        ordered.take(30).forEach { (id,r)->
            val c=study.byId.getValue(id)
            body.tile(if(r.due<=now)"Due now" else date(r.due),c.stem){start("Recall",listOf(c))}
        }
    }}
    fun collection(name:String,glyph:Int,tint:Int,list:List<Card>,empty:String) {
        link(name,"",glyph,tint,list.size.toString()){
            var limit=20
            open {
                heading("Collection",name)
                if(list.isEmpty()) {
                    caption(empty)
                    body.button("Try 5 questions"){mixed()}
                } else {
                    body.button("Practise up to 10"){start(name,list.shuffled().take(10))}
                    list.take(limit).forEach { c->
                        p.notes[c.id]?.let{caption(it)}
                        questionTile(c)
                    }
                    if(limit<list.size)body.button("Show more",false){limit+=20;redraw()}
                }
            }
        }
    }
    collection("Missed or unsure",2,4,errors,"Missed answers, guesses and assisted attempts will appear here.")
    collection("Saved questions",7,3,cards.filter{it.id in p.saved},"Tap Save during practice to bookmark a question.")
    collection("Memory cues",8,2,cards.filter{it.id in p.notes},"Write a cue beneath an answer explanation to collect it here.")
    if(next!=null && (due.isNotEmpty() || errors.isNotEmpty()))link("Field notes","Worked examples by chapter",1,0){open{notebook()}}
    p.recent?.let{s->link("Last practice    ·    ${s.score}/${s.ids.size}",s.title,3,1){open{summary(s)}}}
    val weak=study.weak()
    if(weak.isNotEmpty()){
        section("Weak sections")
        weak.take(5).forEach{t->
            val items=study.topic(t)
            link(study.bank.topics.getValue(t).title,"${percent(items)}   ·   ${items.count{p.records[it.id]?.missed==true}} unresolved",33,4){open{detail(t)}}
        }
    }
    section("By question type")
    listOf("Case","Numerical","Code","Diagram","Concept","Challenge").forEachIndexed{i,kind->
        val items=cards.filter{it.kind==kind}
        link(kind,status(items),listOf(3,33,25,27,18,1)[i],i){practice(kind,items,10)}
    }
}
private fun MainActivity.flash()=start("Flash recall",study.session(cards.filter{it.kind=="Concept"},8,now),true)

internal fun MainActivity.exams() {
    heading("Timed practice   ·   Target ${targetLabel(p.target)}/100","Mock exams")
    val exam=p.exam
    if(exam!=null) {
        body.box(fill=colors.surface,pad=18,gap=16) {
            label(exam.title,17,bold=true)
            clock=label(timeLeft(exam),33,colors.teal,true,gap=9)
            label("${exam.answered} answered    ·    ${exam.blanks} blank    ·    ${exam.flags.size} flagged",14,colors.soft,gap=8)
            meter(100*exam.answered/exam.ids.size)
            button("Resume paper"){play(exam)}
            button("Submit now",false){submitDialog(exam)}
        }
    } else {
        hero(2,"QUICK DIAGNOSTIC","Find your\nbaseline","20 questions  ·  24 min","Start diagnostic   →"){
            ask("Start the diagnostic?","Two questions per chapter. The clock keeps running when you leave. Answers appear after submission.","Start"){
                val s=study.checkpoint(now);p.exam=s;save();play(s)
            }
        }
        section("Full papers","Timer"){open{settings()}}
        caption("100 questions   ·   ${p.minutes} minutes   ·   1 mark each")
        fun paper(name:String,description:String,split:List<Int>,icon:Int,tint:Int) {
            link(name,description,icon,tint){startPaper(name,split)}
        }
        paper("Model layout","Chapter order and counts based on the NEC sample.",modelSplit,3,0)
        paper("Balanced mock","10 per chapter, shuffled across all 60 sections.",evenSplit,36,3)
    }
    section("History","Exam guide"){open{sources()}}
    val full=p.mocks.filter{it.full}
    if(full.isNotEmpty())statRow("${full.maxOf{it.score}}" to "Best score","${full.size}" to "Papers","${full.count{it.score>=p.target}}" to "At target")
    if(p.mocks.isEmpty())body.tile("No papers submitted","Your scores and detailed answer reviews will appear here.")
    p.mocks.forEach {s->link(s.title,date(s.finished),if(s.full)3 else 19,if(s.full)0 else 2,"${s.score}/${s.ids.size}"){open{summary(s)}}}
}
