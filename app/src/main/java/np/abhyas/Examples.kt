package np.abhyas

import android.content.Context
import android.graphics.*
import android.text.SpannableString
import android.text.style.ForegroundColorSpan
import android.view.View
import android.widget.HorizontalScrollView
import android.widget.LinearLayout
import android.widget.TextView

internal fun MainActivity.notebook() {
    heading("Quick reference","Field notes")
    val methods=cards.filter{it.worked}.distinctBy{it.family}
    caption("${methods.size} worked methods. Try each example from memory, then check the reasoning and practise with new values.")
    chapters.forEachIndexed {i,title->
        val examples=methods.filter{it.chapter==i+1}
        body.tile("${i+1}   $title","${examples.size} methods   ·   6 guided cases"){open {
            methods(examples,title)
            body.button("Study 6 worked examples",false){workshop(lessonDays[i].topics)}
            body.kicker("Guided cases")
            topicKeys.filter{it.substringBefore('.').toInt()==i+1}.forEach { t->
                val topic=study.bank.topics.getValue(t)
                body.tile(topic.guide.name,"$t   ${topic.title}"){open{detail(t)}}
            }
        }}
    }
}

internal fun MainActivity.methods(list:List<Card>,title:String) {
    heading("Worked examples",title)
    list.distinctBy{it.family}.forEach { c->
        body.tile("${c.topic}   ·   ${c.kind}",c.note) {example(c)}
    }
}

internal fun MainActivity.example(c:Card) {
    var step=0
    open {
        heading("Worked example   ·   ${c.topic}",study.bank.topics.getValue(c.topic).title)
        prompt(c)
        visual(c)
        body.button("Scratchpad",false){scratch(c)}
        if(step>=1)body.tile("1    Choose the rule",c.note)
        if(step>=2) {
            body.box(fill=colors.wash,pad=16,gap=14) {
                label("2    Work it out",17,colors.teal,true)
                label(c.answers[0].why,16,gap=8)
                label("Answer    ${c.answers[0].text}",18,colors.teal,true,gap=8)
            }
            body.kicker("Common mistakes")
            c.answers.drop(1).forEach {body.tile(it.text,it.why)}
            caption("Reading an example does not count toward your accuracy.")
        }
        foot.pad(14,9)
        if(step<2)foot.button(if(step==0)"Show the rule" else "Reveal solution",gap=0){step++;redraw()}
        else foot.button("Try new values   →",gap=0){
            practice("Apply the method",study.families.getValue(c.family).filter{it.id!=c.id},1)
        }
    }
}

internal fun MainActivity.visual(c:Card) {
    if(c.figure.isBlank())return
    body.box(fill=colors.wash,pad=12,gap=12){
        if(c.kind=="Diagram" && c.family in diagramFamilies) {
            addView(Schematic(context,c,colors),LinearLayout.LayoutParams(-1,dp(152)))
        } else {
            val code=SpannableString(c.figure)
            val words=Regex("""\b(int|if|else|void|return|for|while|class|template|const|SELECT|FROM|JOIN|ON|printf|std|cout|[0-9]+)\b""")
            for(hit in words.findAll(c.figure)) {
                code.setSpan(ForegroundColorSpan(if(hit.value.first().isDigit())colors.red else colors.teal),
                    hit.range.first,hit.range.last+1,33)
            }
            val scroller=HorizontalScrollView(context)
            scroller.isScrollbarFadingEnabled=false
            scroller.addView(TextView(context).apply {
                typeface=Typeface.MONOSPACE;textSize=15f*typeScale;text=code
                setTextColor(colors.ink);setTextIsSelectable(true);pad(1,5)
            })
            addView(scroller)
        }
    }
}

internal val diagramFamilies=setOf("1.1-series","7.1-postfix","7.2-path","7.5-wait","9.2-astar",
    "9.6-activation","10.3-cpm","6.1-dfa","6.2-parse","9.2-minimax")

// Coordinates use a shared 320 × 152 drawing space. The original text remains available to TalkBack.
internal class Schematic(context:Context,val card:Card,val palette:Palette):View(context) {
    private val pen=Paint(Paint.ANTI_ALIAS_FLAG).apply {
        strokeCap=Paint.Cap.ROUND
        typeface=Typeface.create("sans-serif-medium",Typeface.NORMAL)
        textAlign=Paint.Align.CENTER
    }
    init {contentDescription=card.figure}
    override fun onDraw(canvas:Canvas) {
        val scale=minOf(width/320f,height/152f)
        canvas.translate((width-scale*320)/2,(height-scale*152)/2)
        canvas.scale(scale,scale)
        val n=card.parameter
        fun line(x:Int,y:Int,u:Int,v:Int) {
            pen.color=palette.teal;pen.strokeWidth=2f
            canvas.drawLine(x.toFloat(),y.toFloat(),u.toFloat(),v.toFloat(),pen)
        }
        fun arrow(x:Int,y:Int,u:Int) {
            line(x,y,u,y);line(u-6,y-5,u,y);line(u-6,y+5,u,y)
        }
        fun text(x:Int,y:Int,s:String,size:Int=15) {
            pen.color=palette.ink;pen.textSize=size.toFloat()
            canvas.drawText(s,x.toFloat(),y-(pen.ascent()+pen.descent())/2,pen)
        }
        fun node(x:Int,y:Int,s:String,w:Int=36) {
            pen.color=palette.surface
            canvas.drawRoundRect(x-w/2f,y-17f,x+w/2f,y+17f,10f,10f,pen)
            text(x,y,s)
        }
        when(card.family) {
            "1.1-series"->{
                line(30,40,290,40);line(30,40,30,111);line(290,40,290,111)
                line(30,111,155,111);line(165,111,290,111)
                line(155,94,155,128);line(165,103,165,119)
                node(102,40,"2 Ω",74);node(218,40,"4 Ω",74)
                text(130,95,"+");text(190,95,"−");text(160,139,"${6*n} V")
            }
            "7.1-postfix"->{
                text(160,31,"Postfix stream")
                listOf("$n","2","+","4","×").forEachIndexed{i,value->node(44+i*58,77,value,46)}
                arrow(26,120,294)
            }
            "7.2-path"->{
                line(43,110,160,28);line(160,28,277,110);line(43,110,277,110)
                node(43,110,"A");node(160,28,"B");node(277,110,"C")
                text(85,51,"$n");text(235,51,"2");text(160,130,"${n+5}")
            }
            "7.5-wait"->{
                text(160,27,"FCFS   ·   CPU burst times")
                listOf("P   $n ms","Q   2 ms","R   4 ms").forEachIndexed{i,value->node(60+100*i,75,value,90)}
                arrow(15,116,305)
            }
            "9.2-astar"->{
                listOf(listOf("Node","g","h"),listOf("A","$n","2"),listOf("B","${n+4}","1")).forEachIndexed{i,row->
                    row.forEachIndexed{j,v->if(i==0)text(60+100*j,24,v)else node(60+100*j,25+46*i,v,86)}
                }
            }
            "9.6-activation"->{
                line(25,35,105,35);line(25,115,105,115)
                line(105,35,184,75);line(105,115,184,75)
                text(185,23,"bias −1");line(185,38,185,75)
                node(25,35,"x₁");node(25,115,"x₂");node(86,35,"×3",55);node(86,115,"×−1",55)
                node(185,75,"Σ");arrow(203,75,244);node(282,75,"ReLU",70)
            }
            "10.3-cpm"->{
                line(30,76,115,33);line(30,76,115,119)
                line(115,33,207,76);line(115,119,207,76);arrow(238,76,258)
                node(31,76,"Start",60);node(115,33,"A ($n)",70);node(115,119,"B (${n+2})",70)
                node(207,76,"C (3)",60);node(289,76,"End",56)
            }
            "6.1-dfa"->{
                arrow(1,54,25)
                for(i in 0..3) {
                    val x=44+78*i
                    node(x,54,"q$i")
                    if(i<3){arrow(x+18,54,x+59);text(x+39,33,"a")}
                }
                line(278,72,278,117);line(278,117,44,117);line(44,117,44,73)
                line(38,80,44,73);line(50,80,44,73);text(160,134,"a")
            }
            "6.2-parse"->{
                text(160,21,"Productions")
                node(160,62,"S    →    a S b",194);node(160,109,"S    →    ε",194)
            }
            "9.2-minimax"->{
                for(i in 0..1) {
                    val x=84+i*152
                    line(160,21,x,74);line(x,74,x-38,128);line(x,74,x+38,128)
                    node(x,74,"MIN",60)
                }
                node(160,21,"MAX",60)
                listOf(n,n+5,n+3,n+1).forEachIndexed{i,v->node(46+76*i,128,"$v",52)}
            }
        }
    }
}
