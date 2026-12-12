package np.abhyas


internal fun MainActivity.statRow(vararg pairs:Pair<String,String>) {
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

internal fun MainActivity.insights() {
    heading("Your study record","Progress")
    val (tried,retained,total)=study.progress(cards)
    val full=p.mocks.filter{it.full}
    val due=study.due(now)
    activityChart()
    section("Learning depth","Coverage"){open{coverage()}}
    body.box(fill=colors.surface,pad=16,gap=5){
        box(true){
            addView(Dial(context,tried,total,colors),dp(72),dp(72))
            space(15)
            box(weight=1f) {
                label("$tried of $total methods",16,bold=true)
                label("$retained retained on spaced reviews",14,colors.soft,gap=4)
                track(100*retained/total,colors.green)
            }
        }
        val history=p.records.values
        if(history.isNotEmpty())label("First try without help   ·   ${100*history.count{it.firstHit}/history.size}%",15,colors.teal,true,13)
        label("Retention takes two confident recalls on separate reviews and no unresolved misses.",13,colors.soft,gap=12)
    }
    if(due.isNotEmpty())body.button("Review ${minOf(12,due.size)} due now"){start("Due review",due.take(12))}
    section("Exam target   ·   ${p.target} / 100")
    if(full.isEmpty())link("No full papers yet","Take a timed mock to track exam scores.",33,3){mainTab(3)}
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
    section("By chapter")
    chaptersList(true)
    if(p.history.isNotEmpty())body.kicker("Recent practice")
    p.history.take(15).forEach{s->body.tile("${s.score} / ${s.ids.size}   ·   ${s.title}",date(s.finished)){open{summary(s)}}}
}

internal fun MainActivity.builder() {
    val selected=mutableSetOf<Int>()
    var count=10;var mode="Adaptive";var type="All"
    open {
        heading("Custom practice","Build a set")
        val types=listOf("All","Concept","Case","Numerical","Code","Diagram")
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
        choices("Question pool",modes,mode){mode=it}
        choices("Type",types,type){type=it}
        section("Set length")
        body.box(true) {
            listOf(5,10,20,40).forEachIndexed{i,n->
                if(i>0)space(6)
                button("$n",n==count,1f){count=n;redraw()}
            }
        }
        body.kicker(if(selected.isEmpty())"All chapters" else if(selected.size==1)"1 chapter selected" else "${selected.size} chapters selected")
        caption("Leave every chapter unchecked to include all.")
        chapters.forEachIndexed {i,title->
            val on=i+1 in selected
            body.box(true,if(on)colors.wash else colors.surface,pad=12,gap=6){
                icon(subjectIcons[i],colors.tint(i+1))
                space(12)
                label(title,15,bold=true,weight=1f)
                if(on)icon(16,colors.teal)
                isSelected=on
                tap{if(!selected.add(i+1))selected.remove(i+1);redraw()}
            }
        }
        val n=minOf(count,eligible.distinctBy{it.family}.size)
        foot.pad(14,9)
        if(n>0)foot.button("Start $n questions",gap=0){practice("Custom · $mode",eligible,count)}
        else foot.label("No matches. Change a filter.",15,colors.red,true,center=true)
    }
}
