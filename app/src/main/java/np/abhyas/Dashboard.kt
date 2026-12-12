package np.abhyas

import android.app.AlertDialog
import android.graphics.Color
import android.view.Gravity
import android.widget.LinearLayout
import android.widget.Space
import java.time.format.DateTimeFormatter
import java.util.Locale

private fun MainActivity.statRow(vararg pairs:Pair<String,String>) {
    body.box(true,colors.surface,colors.line,12,10) {
        pairs.forEachIndexed { i,(number,description)->
            if(i>0) addView(android.view.View(this@statRow).apply {setBackgroundColor(colors.line)},dp(1),dp(38))
            box(weight=1f){
                label(number,20,colors.ink,true,center=true)
                label(description,12,colors.soft,gap=1,center=true)
            }
        }
    }
}

internal fun MainActivity.home() {
    val due=study.due(now)
    val answers=p.daily[today.toString()]?:0
    val hits=p.dailyHits[today.toString()]?:0
    val dayItems=topicsFor(day)
    body.box(true) {
        box(weight=1f) {
            label("Abhyas",27,bold=true)
            label("NEC  /  Computer Engineering",13,colors.soft)
        }
        box(true,colors.surface,colors.line,pad=12) {
            layoutParams.width=dp(48)
            minimumHeight=dp(48)
            icon(5)
            contentDescription="Settings"
            tap {open{settings()}}
        }
    }
    val exam=p.exam
    if(exam!=null) {
        body.box(fill=colors.blush,pad=15,gap=12) {
            label("Exam in progress",17,colors.red,true)
            clock=label(timeLeft(exam),23,colors.red,true)
            button("Resume   ·   ${exam.picks.size} answered"){play(exam)}
        }
    } else p.practice?.let { s->
        body.tile("Continue  ·  ${s.title}","Question ${s.index+1} of ${s.ids.size}   ·   Progress saved"){play(s)}
    }
    val date=today.format(DateTimeFormatter.ofPattern("EEE d MMM",Locale.ENGLISH)).uppercase()
    body.box(fill=colors.pine,gap=15) {
        box(pad=18) {
            label("DAY $day / 23       •       $date",12,colors.lime,true)
            val titles=dayItems.map { chapters[it.substringBefore('.').toInt()-1] }.distinct()
            label(if(titles.isEmpty())planName(day) else titles.joinToString(" + "),
                24,Color.WHITE,true,gap=7)
            label(if(day<=15)"${planName(day)}   ·   ${dayItems.count{study.seen(study.topic(it))>0}} of 4 started" else "Review, apply and check your reasoning",14,0xffdeefe5.toInt(),gap=4)
        }
        addView(Himal(this@home),LinearLayout.LayoutParams(-1,dp(82)))
        box(true,pad=12) {
            label(if(day<=15)"Start 12 questions  →" else "Start today’s task  →",16,colors.pine,true,weight=1f,center=true).apply {
                minHeight=dp(50);pad(8,10);background=shape(colors.lime,0,13)
                tap {planAction(day)}
            }
            space(8)
            label("Plan",15,Color.WHITE,true,center=true).apply{
                minHeight=dp(50);layoutParams.width=dp(70);background=shape(0xff255e53.toInt(),0,13)
                contentDescription="23-day plan";tap{open{plan()}}
            }
        }
    }
    body.box(true) {
        button("5 quick MCQs",false,1f){mixed()};space()
        button(if(due.isEmpty())"Flash recall" else "${due.size} due",false,1f){
            if(due.isEmpty())start("Flash recall",study.session(cards.filter{it.kind=="Concept"},6,now),true)
            else start("Due now",due.take(10))
        }
    }
    body.box(true,colors.surface,colors.line,14,13){
        addView(Dial(this@home,answers.coerceAtMost(p.dailyGoal),p.dailyGoal,colors),dp(55),dp(55))
        space(14)
        box(weight=1f) {
            label("$answers of ${p.dailyGoal} today",18,bold=true)
            label(if(answers==0)"Every attempt counts toward your goal." else "$hits correct   ·   ${100*hits/answers}% accuracy",14,colors.soft,gap=2)
        }
        icon(6)
        tap {mainTab(4)}
    }
    paceCard()
    if(dayItems.isNotEmpty()) {
        body.kicker("Today’s lessons")
        dayItems.forEach{t->
            val lesson=study.bank.topics.getValue(t)
            val tested=study.topic(t).filter{it.kind=="Case"}.count{it.id in p.records}
            body.box(true,colors.surface,colors.line,13,8) {
                label(t,14,colors.teal,true,center=true).apply {
                    layoutParams.width=dp(50);minHeight=dp(44);background=shape(colors.wash,0,12)
                }
                space(12)
                box(weight=1f) {
                    label(lesson.title,16,bold=true)
                    label(if(tested==0)lesson.guide.name else "$tested / 2 case questions tried",13,colors.soft,gap=3)
                }
                tap {open{detail(t)}}
            }
        }
    }
    body.kicker("Next steps")
    val weak=study.weak().firstOrNull()
    if(weak!=null) {
        body.tile("Focus on ${study.bank.topics.getValue(weak).title}",
            "${percent(study.topic(weak))}   ·   Short review and new examples"){practice("Focus $weak",study.topic(weak),5)}
    }
    body.tile("Check your baseline","20 questions   ·   One timed diagnostic across all chapters"){mainTab(3)}
    body.tile("Build a practice set","Select chapters, difficulty and length"){builder()}
    body.tile("Field notes","Find a rule, recall it and solve an example"){open{notebook()}}
    body.button("Settings",false){open{settings()}}
}

internal fun MainActivity.insights() {
    heading("Your study record","Progress")
    val (tried,retained,total)=study.progress(cards)
    val full=p.mocks.filter{it.full}
    val due=study.due(now)
    val streak=generateSequence(if((p.daily[today.toString()]?:0)>0)today else today.minusDays(1)){it.minusDays(1)}
        .takeWhile { (p.daily[it.toString()]?:0)>0 }.count()
    statRow("$streak" to "Day streak","$tried" to "Tried","$retained" to "Retained")
    body.box(fill=colors.surface,stroke=colors.line,pad=16,gap=12){
        label("Last 7 days",18,bold=true)
        val days=(6 downTo 0).map{today.minusDays(it.toLong())}
        val max=maxOf(p.dailyGoal,days.maxOf {p.daily[it.toString()]?:0})
        box(true,gap=12){
            days.forEach {date->
                val count=p.daily[date.toString()]?:0
                val right=p.dailyHits[date.toString()]?:0
                val height=90*count/max
                val correct=90*right/max
                box(weight=1f) {
                    gravity=Gravity.CENTER_HORIZONTAL
                    label(count.toString(),12,colors.soft,center=true)
                    addView(Space(context),1,dp(94-height))
                    fun bar(h:Int,color:Int) {
                        if(h>0)addView(android.view.View(context).apply {background=shape(color,0,4)},dp(19),dp(h))
                    }
                    bar(height-correct,colors.apricot)
                    bar(maxOf(2,correct),if(correct==0)colors.line else colors.teal)
                    label(date.dayOfWeek.name.take(2),11,colors.soft,true,gap=6,center=true)
                    contentDescription="$date, $right correct of $count"
                }
            }
        }
        label("Green · correct      Amber · missed",13,colors.soft,gap=9)
    }
    body.kicker("Learning depth")
    body.box(fill=colors.surface,stroke=colors.line,pad=16,gap=9){
        label("$tried / $total methods tried",16,bold=true)
        meter(100*tried/total)
        label("$retained retained on spaced reviews",16,bold=true,gap=12)
        meter(100*retained/total)
        label("Number variants count once. Retained means two confident recalls at a scheduled interval and no unresolved misses for the method.",14,colors.soft,gap=8)
        val attempts=p.records.values
        if(attempts.isNotEmpty())label("First try without help   ·   ${100*attempts.count{it.firstHit}/attempts.size}%",15,colors.teal,true,10)
    }
    body.button("Syllabus coverage",false){open{coverage()}}
    if(due.isNotEmpty())body.button("Review ${minOf(12,due.size)} due now"){start("Due review",due.take(12))}
    body.kicker("Exam target   ·   ${p.target} / 100")
    if(full.isEmpty())body.tile("No full papers yet","Take a timed paper to track your scores separately from practice."){mainTab(3)}
    else {
        val average=full.take(3).map{it.score}.average().toInt()
        statRow("${full.first().score}" to "Latest","$average" to "Recent mean","${full.maxOf{it.score}}" to "Best")
        body.box(fill=colors.surface,stroke=colors.line,pad=16,gap=9) {
            label("Mean of the latest ${minOf(3,full.size)} full papers. ${if(average>=p.target)"Target met on average." else "${p.target-average} more points to target."}",14,colors.soft)
            full.take(5).forEach {s->
                label("${date(s.finished)}     ${s.score}/100",15,bold=true,gap=10)
                meter(s.score)
            }
        }
    }
    body.kicker("Mistake patterns")
    if(p.mistakes.isEmpty())caption("Tag the cause after a missed answer. Each tagged question will appear here.")
    p.mistakes.entries.groupBy{it.value}.toList().sortedByDescending{it.second.size}.forEach{(reason,items)->
        val list=items.map{study.byId.getValue(it.key)}
        body.tile(reason,"${list.size} tagged   ·   ${percent(list)}"){practice(reason,list,10)}
    }
    body.kicker("Chapter breakdown")
    chapters.forEachIndexed{i,name->
        val list=cards.filter{it.chapter==i+1}
        body.tile("${i+1}   $name","${percent(list)}   ·   ${status(list)}"){open{
            heading("Chapter ${i+1}",name)
            topicKeys.filter{it.startsWith("${i+1}.")}.forEach{t->
                body.tile("$t   ${study.bank.topics.getValue(t).title}","${percent(study.topic(t))}   ·   ${status(study.topic(t))}"){open{detail(t)}}
            }
        }}
    }
    if(p.history.isNotEmpty())body.kicker("Recent practice")
    p.history.take(15).forEach{s->body.tile("${s.score} / ${s.ids.size}   ·   ${s.title}",date(s.finished)){open{summary(s)}}}
}

internal fun MainActivity.resultStats(s:Session) {
    statRow("${s.score*100/s.ids.size}%" to "Score","${s.duration/1000/maxOf(1,s.elapsed.size)}s" to "Avg. active","${s.flags.size+s.unsure.size}" to "Uncertain")
    val errors=s.ids.filter{s.picks[it]!=0}
    if(errors.isNotEmpty()){
        val worst=errors.groupingBy{study.byId.getValue(it).topic}.eachCount().maxBy{it.value}.key
        val title=study.bank.topics.getValue(worst).title
        body.tile("Revisit $worst  ·  $title","Study the approach before your next attempt."){open{detail(worst)}}
    }
    if(s.mock && s.full)caption(if(s.score>=p.target)"You met your ${p.target}-point target." else "${p.target-s.score} points to reach your target of ${p.target}.")
}

internal fun MainActivity.builder() {
    val selected=mutableSetOf<Int>()
    var count=10;var mode="Adaptive";var type="All"
    open {
        heading("Custom practice","Build a set")
        val choices=listOf("All","Concept","Case","Numerical","Code","Diagram")
        val modes=listOf("Adaptive","Unseen","Missed","Saved","Foundation","Applied")
        val eligible=cards.filter {c->
            (selected.isEmpty() || c.chapter in selected) && (type=="All" || c.kind==type) && when(mode){
                "Unseen"->c.id !in p.records
                "Missed"->p.records[c.id]?.missed==true
                "Saved"->c.id in p.saved
                "Foundation"->c.kind=="Concept"
                "Applied"->c.kind!="Concept"
                else->true
            }
        }
        fun choose(title:String,values:List<String>,action:(String)->Unit){
            dialog=AlertDialog.Builder(this).setTitle(title).setItems(values.toTypedArray()){_,i->action(values[i]);redraw()}.show()
        }
        body.tile("Pool   ·   $mode","Choose difficulty or use your study history"){choose("Question pool",modes){mode=it}}
        body.tile("Question type   ·   $type"){choose("Question type",choices){type=it}}
        body.box(true) {
            listOf(5,10,20,40).forEachIndexed{i,n->
                if(i>0)space(6)
                button("$n",n==count,1f){count=n;redraw()}
            }
        }
        body.kicker(if(selected.isEmpty())"All chapters" else "${selected.size} chapters selected")
        caption("Leave every chapter unchecked to include all.")
        chapters.forEachIndexed {i,title->
            body.tile("${if(i+1 in selected)"✓" else "○"}    ${i+1}  $title"){
                if(!selected.add(i+1))selected.remove(i+1)
                redraw()
            }
        }
        val n=minOf(count,eligible.distinctBy{it.family}.size)
        foot.pad(14,9)
        if(n>0)foot.button("Start $n questions",gap=0){practice("Custom · $mode",eligible,count)}
        else foot.label("No matches. Change a filter.",15,colors.red,true,center=true)
    }
}
